import { Fragment, useState } from 'react'
import { Link, useNavigate, useParams, useSearchParams } from 'react-router-dom'
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { api, BrowsedMessage } from '../lib/api'
import { useApp } from '../lib/app'
import { ago, bytes, compact, dateTime, prettyJson } from '../lib/format'
import { Card, Code, ConfirmDelete, Empty, ErrorNotice, LagBadge, Progress, Segments, Skeleton, StatTile, Tabs } from '../components/ui'
import { ColumnChart } from '../components/charts'
import { GroupTable } from '../components/GroupPanel'
import ProducerPanel from '../components/ProducerPanel'
import { Select } from '../components/Select'
import { IconChevron, IconPlus, IconProduce, IconRefresh, IconTrash } from '../components/icons'

type Tab = 'partitions' | 'messages' | 'consumers' | 'produce' | 'config'

export default function TopicDetailPage() {
  const { name = '' } = useParams()
  const { user, refreshMs, toast } = useApp()
  const navigate = useNavigate()
  const qc = useQueryClient()
  const [params, setParams] = useSearchParams()
  const tab = (params.get('tab') as Tab) ?? 'partitions'
  const setTab = (t: Tab) => setParams({ tab: t }, { replace: true })
  const [deleting, setDeleting] = useState(false)
  const [hard, setHard] = useState(false)

  const stats = useQuery({ queryKey: ['topic-stats', user, name], queryFn: () => api.topicStats(user, name), refetchInterval: refreshMs })
  const groups = useQuery({ queryKey: ['groups', user, name], queryFn: () => api.groups(user, name), refetchInterval: refreshMs })

  const del = useMutation({
    mutationFn: () => api.deleteTopic(user, name, hard),
    onSuccess: () => {
      toast('good', `Topic ${name} deleted`)
      qc.invalidateQueries({ queryKey: ['overview'] })
      navigate('/topics')
    },
    onError: (e) => toast('critical', 'Could not delete topic', (e as Error).message),
  })

  const s = stats.data
  if (stats.error) {
    return (
      <>
        <div className="crumbs"><Link to="/topics">Topics</Link> / {name}</div>
        <ErrorNotice error={stats.error} />
      </>
    )
  }

  return (
    <>
      <div className="page-head">
        <div>
          <div className="crumbs"><Link to="/topics">Topics</Link> / {name}</div>
          <div className="row">
            <h1>{name}</h1>
            {s && <span className="badge">{s.topic.type}</span>}
            {s?.topic.environment && <span className="badge info">{s.topic.environment}</span>}
            {s?.topic.tags.map((t) => <span key={t} className="tag">{t}</span>)}
          </div>
          {s?.topic.description && <p>{s.topic.description}</p>}
        </div>
        <div className="spacer" />
        <button className="btn" onClick={() => setTab('produce')}><IconProduce /> Produce</button>
        <button className="btn danger" onClick={() => setDeleting(true)}><IconTrash /> Delete</button>
      </div>

      <div className="tiles">
        <StatTile label="Messages" info="Messages currently retained across all partitions of this topic" value={s ? compact(s.topic.messages) : '–'}
          note={s ? `Last message ${ago(s.topic.latestTimestamp)}` : undefined}
          visual={s ? <Segments items={s.partitions.map((p) => ({ label: `P${p.partition}`, value: p.messages }))} /> : undefined} />
        <StatTile label="Partitions" value={s?.topic.partitions ?? '–'} info="Ordered slices of the topic; each is stored as its own table"
          visual={s ? (() => {
            const up = s.partitions.filter((p) => p.available).length
            return <Progress value={s.partitions.length ? up / s.partitions.length : 0} tone={up === s.partitions.length ? 'accent' : 'warning'}
              caption={`${up} of ${s.partitions.length} available`} />
          })() : undefined} />
        <StatTile label="Size on disk" value={s ? bytes(s.totalSizeBytes) : '–'} info="Storage used by all partition tables, including indexes"
          visual={s ? <Segments items={s.partitions.map((p) => ({ label: `P${p.partition}`, value: p.sizeBytes ?? 0 }))} format={bytes}
            caption={(() => {
              const big = [...s.partitions].sort((a, b) => (b.sizeBytes ?? 0) - (a.sizeBytes ?? 0))[0]
              return big ? `Largest: P${big.partition} · ${bytes(big.sizeBytes)}` : undefined
            })()} /> : undefined} />
        <StatTile label="Retention" info="How long messages are kept before the cleanup policy applies" value={s ? `${s.topic.retentionHours}h` : '–'} note={s?.topic.cleanupPolicy ? `Cleanup: ${s.topic.cleanupPolicy}` : undefined} />
        <StatTile label="Consumer lag" info="Messages not yet acknowledged, summed across this topic's consumer groups" value={s ? compact(s.topic.totalLag) : '–'}
          badge={s && s.topic.consumerGroups > 0 ? <LagBadge lag={s.topic.totalLag} /> : undefined}
          visual={s ? (() => {
            const owed = s.topic.messages * s.topic.consumerGroups
            return <Progress value={owed ? 1 - s.topic.totalLag / owed : 0} tone={s.topic.totalLag ? 'warning' : 'good'}
              caption={owed ? `${(owed - s.topic.totalLag).toLocaleString()} of ${owed.toLocaleString()} acknowledged` : 'No consumer groups yet'} />
          })() : undefined}
          note={s ? `${s.topic.consumerGroups} groups, ${s.topic.liveMembers} live members` : undefined} />
      </div>

      <Tabs<Tab>
        value={tab}
        onChange={setTab}
        tabs={[
          { id: 'partitions', label: 'Partitions', count: s?.topic.partitions },
          { id: 'messages', label: 'Messages' },
          { id: 'consumers', label: 'Consumer groups', count: groups.data?.length },
          { id: 'produce', label: 'Produce' },
          { id: 'config', label: 'Configuration' },
        ]}
      />

      {tab === 'partitions' && (stats.isLoading ? <Skeleton /> : s && (
        <div className="stack">
          <Card title="Messages per partition" info="Uneven bars mean keys are not spread evenly">
            <ColumnChart
              data={s.partitions.map((p) => ({ label: String(p.partition), value: p.messages }))}
              tooltip={(d) => <><b>Partition {d.label}</b><div>{d.value.toLocaleString()} messages</div></>}
            />
          </Card>
          <Card pad={false} title="Partitions" info="Offsets, size and latest activity per partition. Browse opens its messages.">
            <div className="table-wrap">
              <table>
                <thead>
                  <tr>
                    <th className="num">Partition</th><th>Table</th><th className="num">Earliest offset</th><th className="num">Latest offset</th>
                    <th className="num">Messages</th><th className="num">Size</th><th>Last message</th><th />
                  </tr>
                </thead>
                <tbody>
                  {s.partitions.map((p) => (
                    <tr key={p.partition}>
                      <td className="num">{p.partition}</td>
                      <td className="mono muted">{name}_partition_{p.partition}{!p.available && <span className="badge critical" style={{ marginLeft: 8 }}>missing</span>}</td>
                      <td className="num">{p.earliestOffset ?? '–'}</td>
                      <td className="num">{p.latestOffset ?? '–'}</td>
                      <td className="num">{p.messages.toLocaleString()}</td>
                      <td className="num">{bytes(p.sizeBytes)}</td>
                      <td className="muted">{ago(p.latestTimestamp)}</td>
                      <td><button className="btn sm" onClick={() => setParams({ tab: 'messages', partition: String(p.partition) })}>Browse</button></td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          </Card>
        </div>
      ))}

      {tab === 'messages' && s && <MessagesTab topic={name} partitions={s.topic.partitions} initialPartition={params.get('partition')} />}

      {tab === 'consumers' && <ConsumersTab topic={name} />}

      {tab === 'produce' && s && <Card><ProducerPanel topic={name} partitions={s.topic.partitions} /></Card>}

      {tab === 'config' && <ConfigTab topic={name} />}

      {deleting && (
        <ConfirmDelete name={name} what="topic" busy={del.isPending} onCancel={() => setDeleting(false)} onConfirm={() => del.mutate()}>
          <p style={{ margin: 0 }}>
            {s?.topic.cleanupPolicy === 'compact' && !hard
              ? 'This topic uses the compact policy: its data is kept and the topic is archived, so the name cannot be reused.'
              : 'All partitions and their messages will be dropped. Consumer groups on this topic are removed too.'}
          </p>
          <label className="check">
            <input type="checkbox" checked={hard} onChange={(e) => setHard(e.target.checked)} />
            Hard delete: always drop the data and free the topic name
          </label>
        </ConfirmDelete>
      )}
    </>
  )
}

function MessagesTab({ topic, partitions, initialPartition }: { topic: string; partitions: number; initialPartition: string | null }) {
  const { user } = useApp()
  const [partition, setPartition] = useState<string>(initialPartition ?? 'all')
  const [mode, setMode] = useState<'newest' | 'from'>('newest')
  const [from, setFrom] = useState(1)
  const [limit, setLimit] = useState(50)
  const [live, setLive] = useState(false)
  const [open, setOpen] = useState<string | null>(null)

  const opts = {
    ...(partition !== 'all' && { partition: Number(partition) }),
    ...(mode === 'from' && partition !== 'all' && { from }),
    limit,
  }
  const q = useQuery({
    queryKey: ['messages', user, topic, opts],
    queryFn: () => api.messages(user, topic, opts),
    refetchInterval: live ? 2000 : false,
  })
  const messages = q.data?.messages ?? []
  // All partitions: the broker already merges newest-first by exact timestamp.
  // One partition: the broker returns ascending offsets, so flip for "newest first".
  const ordered = mode === 'newest' && partition !== 'all' ? [...messages].reverse() : messages
  const idOf = (m: BrowsedMessage) => `${m.partition}:${m.offset}`

  return (
    <Card
      pad={false}
      title="Messages"
      info="Reading here never moves a consumer group's offset"
      actions={
        <div className="row wrap">
          <Select ariaLabel="Partition" width={160} size="sm" value={String(partition)}
            onChange={(v) => { setPartition(v); if (v === 'all') setMode('newest') }}
            options={[
              { value: 'all', label: 'All partitions' },
              ...Array.from({ length: partitions }, (_, i) => ({ value: String(i), label: `Partition ${i}` })),
            ]} />
          <Select ariaLabel="Order" width={150} size="sm" value={mode} onChange={setMode} disabled={partition === 'all'}
            options={[
              { value: 'newest', label: 'Newest first' },
              { value: 'from', label: 'From offset…' },
            ]} />
          {mode === 'from' && <input style={{ width: 100 }} type="number" min={0} value={from} onChange={(e) => setFrom(Number(e.target.value))} aria-label="From offset" />}
          <Select ariaLabel="Messages per page" width={110} size="sm" value={limit} onChange={setLimit}
            options={[20, 50, 100, 250, 500].map((n) => ({ value: n, label: `${n} rows` }))} />
          <label className="check small"><input type="checkbox" checked={live} onChange={(e) => setLive(e.target.checked)} /> Tail</label>
          <button className="btn icon" onClick={() => q.refetch()} aria-label="Refresh"><IconRefresh /></button>
        </div>
      }
    >
      <ErrorNotice error={q.error} />
      {q.isLoading ? <Skeleton rows={5} /> : ordered.length === 0 ? (
        <Empty title="No messages">Produce some from the Produce tab.</Empty>
      ) : (
        <div className="table-wrap">
          <table>
            <thead>
              <tr><th /><th className="num">Partition</th><th className="num">Offset</th><th>Timestamp</th><th>Key</th><th>Value</th></tr>
            </thead>
            <tbody>
              {ordered.map((m) => {
                const id = idOf(m)
                const isOpen = open === id
                const value = prettyJson(m.value)
                const headers = prettyJson(m.headers)
                return (
                  <Fragment key={id}>
                    <tr className="clickable msg-row" onClick={() => setOpen(isOpen ? null : id)}>
                      <td style={{ width: 28 }}><IconChevron open={isOpen} /></td>
                      <td className="num">{m.partition}</td>
                      <td className="num">{m.offset}</td>
                      <td className="muted" style={{ whiteSpace: 'nowrap' }}>{dateTime(m.timestamp)}</td>
                      <td className="mono">{m.key ?? <span className="faint">null</span>}</td>
                      <td><div className="msg-value">{m.value}</div></td>
                    </tr>
                    {isOpen && (
                      <tr className="msg-detail">
                        <td colSpan={6} style={{ padding: 16 }}>
                          <div className="grid-2">
                            <div>
                              <h3 style={{ marginBottom: 8 }}>Value {value.isJson && <span className="badge info">JSON</span>}</h3>
                              <Code>{value.text}</Code>
                            </div>
                            <div className="stack" style={{ gap: 12 }}>
                              <dl className="kv">
                                <dt>Partition / offset</dt><dd className="num">{m.partition} / {m.offset}</dd>
                                <dt>Key</dt><dd className="mono">{m.key ?? 'null'}</dd>
                                <dt>Timestamp</dt><dd>{dateTime(m.timestamp)}</dd>
                                <dt>Stored at</dt><dd>{dateTime(m.createdAt)}</dd>
                                <dt>Size</dt><dd>{bytes(new Blob([m.value ?? '']).size)}</dd>
                              </dl>
                              <div>
                                <h3 style={{ marginBottom: 8 }}>Headers</h3>
                                {m.headers && m.headers !== 'null' ? <Code>{headers.text}</Code> : <span className="faint small">No headers</span>}
                              </div>
                            </div>
                          </div>
                        </td>
                      </tr>
                    )}
                  </Fragment>
                )
              })}
            </tbody>
          </table>
        </div>
      )}
    </Card>
  )
}

function ConsumersTab({ topic }: { topic: string }) {
  const { user, refreshMs, toast } = useApp()
  const qc = useQueryClient()
  const [name, setName] = useState('')
  const groups = useQuery({ queryKey: ['groups', user, topic], queryFn: () => api.groups(user, topic), refetchInterval: refreshMs })
  const create = useMutation({
    mutationFn: () => api.createGroup(user, topic, name.trim()),
    onSuccess: () => {
      toast('good', `Consumer group ${name} created`, 'It starts at the beginning of every partition')
      setName('')
      qc.invalidateQueries()
    },
    onError: (e) => toast('critical', 'Could not create group', (e as Error).message),
  })

  return (
    <Card
      pad={false}
      title="Consumer groups"
      info="Each group tracks its own committed offset per partition"
      actions={
        <form className="row" onSubmit={(e) => { e.preventDefault(); if (name.trim()) create.mutate() }}>
          <input style={{ width: 200 }} placeholder="New group name" value={name} onChange={(e) => setName(e.target.value)} />
          <button className="btn primary" disabled={!name.trim() || create.isPending}><IconPlus /> Create</button>
        </form>
      }
    >
      <ErrorNotice error={groups.error} />
      {groups.isLoading ? <Skeleton /> : !groups.data?.length ? (
        <Empty title="No consumer groups">Create one to start consuming this topic.</Empty>
      ) : (
        <GroupTable groups={groups.data} />
      )}
    </Card>
  )
}

function ConfigTab({ topic }: { topic: string }) {
  const { user } = useApp()
  const meta = useQuery({ queryKey: ['topic', user, topic], queryFn: () => api.topic(user, topic) })
  const m = meta.data
  if (!m) return <Card><Skeleton /></Card>
  return (
    <div className="grid-2">
      <Card title="Settings" info="The topic's configuration as stored by the broker">
        <dl className="kv">
          <dt>Name</dt><dd>{m.topicName}</dd>
          <dt>Type</dt><dd>{m.type}</dd>
          <dt>Partitions</dt><dd>{m.partitions}</dd>
          <dt>Retention</dt><dd>{m.retentionHours} hours</dd>
          <dt>Cleanup policy</dt><dd>{m.cleanupPolicy}</dd>
          <dt>Replication factor</dt><dd>{m.replicationFactor} <span className="faint small">(stored only; single broker)</span></dd>
          <dt>Environment</dt><dd>{m.environment ?? '–'}</dd>
          <dt>Owner team</dt><dd>{m.ownerTeam ?? '–'}</dd>
          <dt>Tags</dt><dd>{m.tags?.length ? m.tags.join(', ') : '–'}</dd>
          <dt>Created</dt><dd>{dateTime(m.createdAt)}</dd>
          <dt>ID</dt><dd className="mono small">{m.id}</dd>
        </dl>
      </Card>
      <Card title="Raw metadata" info="As returned by GET /user/{user}/topic/{topic}">
        <Code>{JSON.stringify(m, null, 2)}</Code>
      </Card>
    </div>
  )
}

