import { useCallback, useEffect, useMemo, useRef, useState } from 'react'
import { Link, useSearchParams } from 'react-router-dom'
import { useQuery, useQueryClient } from '@tanstack/react-query'
import { api } from '../lib/api'
import { useApp } from '../lib/app'
import { useOverview } from '../lib/hooks'
import { compact, dateTime, prettyJson } from '../lib/format'
import { Card, Empty, LagBadge, StatTile, StateBadge } from '../components/ui'
import { IconCheck, IconPause, IconPlay, IconStop } from '../components/icons'
import { Select } from '../components/Select'

interface LiveMessage {
  partition: number
  offset: number
  key: string
  value: string
  timestamp: string
  session: string
  acked: boolean
  receivedAt: number
}

const MAX_FEED = 500
const newInstanceId = () => `ui-${Math.random().toString(36).slice(2, 8)}`

export default function LivePage() {
  const { user, toast, refreshMs } = useApp()
  const qc = useQueryClient()
  const overview = useOverview()
  const [params, setParams] = useSearchParams()
  const topics = overview.data?.topicSummaries ?? []
  const topic = params.get('topic') ?? topics[0]?.name ?? ''
  const groupsQ = useQuery({
    queryKey: ['groups', user, topic],
    queryFn: () => api.groups(user, topic),
    enabled: !!topic,
    refetchInterval: refreshMs,
  })
  const groups = groupsQ.data ?? []
  const group = params.get('group') ?? groups[0]?.name ?? ''
  const groupStatus = groups.find((g) => g.name === group)

  const [instanceId, setInstanceId] = useState(newInstanceId)
  const [autoAck, setAutoAck] = useState(true)
  const [pollMs, setPollMs] = useState(1000)

  const [running, setRunning] = useState(false)
  const [state, setState] = useState<string>('IDLE')
  const [stateNote, setStateNote] = useState<string>('')
  const [assignment, setAssignment] = useState<{ partition: number; session: string }[]>([])
  const [feed, setFeed] = useState<LiveMessage[]>([])
  const [paused, setPaused] = useState(false)
  const [received, setReceived] = useState(0)
  const [acked, setAcked] = useState(0)
  const source = useRef<EventSource | null>(null)
  /** Instance id and user the open stream was started with (the input may change after a restart). */
  const streamOwner = useRef<{ user: string; instanceId: string } | null>(null)
  const buffer = useRef<LiveMessage[]>([])
  const pausedRef = useRef(paused)
  pausedRef.current = paused
  const sessionFor = useRef<Map<number, string>>(new Map())

  const flush = useCallback(() => {
    if (!buffer.current.length) return
    const items = buffer.current
    buffer.current = []
    setFeed((f) => [...items.reverse(), ...f].slice(0, MAX_FEED))
  }, [])

  const stop = useCallback(async (silent?: boolean) => {
    const owner = streamOwner.current ?? { user, instanceId }
    source.current?.close()
    source.current = null
    streamOwner.current = null
    setRunning(false)
    setState('LEFT')
    setAssignment([])
    try { await api.liveStop(owner.user, owner.instanceId) } catch { /* already gone */ }
    if (!silent) toast('info', 'Consumer stopped', 'It left the group; other members rebalance')
    qc.invalidateQueries({ queryKey: ['groups'] })
  }, [user, instanceId, toast, qc])

  const start = (id: string) => {
    if (!topic || !group) return
    setFeed([])
    setReceived(0)
    setAcked(0)
    setStateNote('')
    setState('JOINING')
    setRunning(true)
    const es = new EventSource(api.liveUrl(user, topic, group, { instanceId: id, autoAck, pollMs }))
    source.current = es
    streamOwner.current = { user, instanceId: id }

    es.addEventListener('status', (e) => {
      const d = JSON.parse((e as MessageEvent).data)
      setState(d.state)
      setStateNote(d.message ?? '')
    })
    es.addEventListener('assignment', (e) => {
      const d = JSON.parse((e as MessageEvent).data)
      setAssignment(d.partitions)
      sessionFor.current = new Map(d.partitions.map((p: { partition: number; session: string }) => [p.partition, p.session]))
      qc.invalidateQueries({ queryKey: ['groups'] })
    })
    es.addEventListener('message', (e) => {
      const d = JSON.parse((e as MessageEvent).data)
      buffer.current.push({ ...d, receivedAt: Date.now() })
      setReceived((n) => n + 1)
      if (d.acked) setAcked((n) => n + 1)
      if (!pausedRef.current) flush()
    })
    es.addEventListener('error', (e) => {
      const data = (e as MessageEvent).data
      if (data) {
        // Error sent by the broker: stop for good
        const d = JSON.parse(data)
        toast('critical', 'Live consumer stopped', d.message)
        es.close()
        setRunning(false)
        setState('ERROR')
        setStateNote(d.message)
      } else if (es.readyState === EventSource.CLOSED) {
        setRunning(false)
        setState('ERROR')
        setStateNote('Lost connection to the broker')
      } else {
        setState('JOINING')
        setStateNote('Connection dropped, reconnecting…')
      }
    })
  }

  // Leave the group when navigating away
  // Leave the group when navigating away. Runs on unmount only: changing the instance id input (or
  // generating a new one on restart) must not close the stream that was just opened.
  useEffect(() => () => {
    const owner = streamOwner.current
    source.current?.close()
    source.current = null
    if (owner) api.liveStop(owner.user, owner.instanceId).catch(() => {})
  }, [])
  useEffect(() => { if (!paused) flush() }, [paused, flush])

  const ack = async (m: LiveMessage) => {
    const session = sessionFor.current.get(m.partition)
    if (!session) {
      toast('critical', `Partition ${m.partition} is no longer assigned to this consumer`)
      return
    }
    try {
      const r = await api.liveAck(user, { session, partition: m.partition, offset: m.offset })
      if (!r.connected) {
        toast('critical', 'Ack rejected', 'The session changed during a rebalance; the message will be redelivered')
        return
      }
      setFeed((f) => f.map((x) => (x.partition === m.partition && x.offset <= m.offset ? { ...x, acked: true } : x)))
      setAcked((n) => n + feed.filter((x) => x.partition === m.partition && x.offset <= m.offset && !x.acked).length)
      qc.invalidateQueries({ queryKey: ['groups'] })
    } catch (e) {
      toast('critical', 'Ack failed', (e as Error).message)
    }
  }

  const topicMeta = topics.find((t) => t.name === topic)
  const mine = useMemo(() => new Set(assignment.map((a) => a.partition)), [assignment])

  return (
    <>
      <div className="page-head">
        <div>
          <h1>Live consumer</h1>
          <p>Join a consumer group from the browser and watch messages arrive. Open a second tab to see a rebalance.</p>
        </div>
      </div>

      {!overview.isLoading && topics.length === 0 ? (
        <Card><Empty title="No topics yet" action={<Link className="btn primary" to="/topics?create=1">Create a topic</Link>} /></Card>
      ) : (
        <div className="stack">
          <Card title="Consumer" actions={<StateBadge state={running ? state : state === 'ERROR' ? 'ERROR' : 'IDLE'} />}>
            <div className="form-grid">
              <div className="field">
                <span id="live-topic-label">Topic</span>
                <Select labelledBy="live-topic-label" value={topic} disabled={running} onChange={(v) => setParams({ topic: v })}
                  options={topics.map((t) => ({
                    value: t.name,
                    label: t.name,
                    meta: `${t.partitions} partition${t.partitions === 1 ? '' : 's'} · ${compact(t.messages)} messages`,
                    aside: <span className="faint small">{t.consumerGroups} group{t.consumerGroups === 1 ? '' : 's'}</span>,
                  }))} />
              </div>
              <div className="field">
                <span id="live-group-label">Consumer group</span>
                <Select labelledBy="live-group-label" value={group || undefined} disabled={running || groupsQ.isLoading}
                  placeholder={groupsQ.isLoading ? 'Loading groups…' : 'No groups on this topic'}
                  onChange={(v) => setParams({ topic, group: v })}
                  options={groups.map((g) => ({
                    value: g.name,
                    label: g.name,
                    meta: `${g.members} live member${g.members === 1 ? '' : 's'} · ${g.totalLag ? `${g.totalLag.toLocaleString()} behind` : 'caught up'}`,
                    aside: <StateBadge state={g.state} />,
                  }))}
                  empty={`No consumer groups on ${topic} yet.`}
                  footer={topic && <Link to={`/topics/${topic}?tab=consumers`}>+ Create a group on {topic}</Link>} />
                {!groupsQ.isLoading && !groups.length && topic && (
                  <span className="hint"><Link to={`/topics/${topic}?tab=consumers`}>Create a group</Link> first.</span>
                )}
              </div>
              <label className="field">
                <span>Instance ID</span>
                <input value={instanceId} disabled={running} onChange={(e) => setInstanceId(e.target.value)} />
                <span className="hint">Each instance gets a share of the partitions.</span>
              </label>
              <div className="field">
                <span id="live-poll-label">Poll every</span>
                <Select labelledBy="live-poll-label" value={pollMs} disabled={running} onChange={setPollMs}
                  options={[
                    { value: 250, label: '250 ms', meta: 'Fastest; most requests' },
                    { value: 1000, label: '1 s', meta: 'Balanced' },
                    { value: 3000, label: '3 s', meta: 'Lightest on the broker' },
                  ]} />
              </div>
            </div>
            <div className="row wrap" style={{ marginTop: 16 }}>
              <label className="check">
                <input type="checkbox" checked={autoAck} disabled={running} onChange={(e) => setAutoAck(e.target.checked)} />
                Acknowledge automatically
              </label>
              <span className="small faint">
                {autoAck ? 'Offsets are committed as soon as messages are delivered.' : 'Commit with the Ack button. Up to 10 unacknowledged messages per partition are delivered.'}
              </span>
              <div className="spacer" />
              {running ? (
                <button className="btn danger" onClick={() => stop()}><IconStop /> Stop and leave group</button>
              ) : (
                <button className="btn primary" disabled={!topic || !group} onClick={() => { const id = state === 'LEFT' ? newInstanceId() : instanceId; setInstanceId(id); start(id) }}>
                  <IconPlay /> Start consuming
                </button>
              )}
            </div>
            {stateNote && <div className={`notice ${state === 'ERROR' ? 'critical' : 'info'}`} style={{ marginTop: 12 }}>{stateNote}</div>}
          </Card>

          <div className="tiles" style={{ marginBottom: 0 }}>
            <StatTile label="Received" value={received.toLocaleString()} />
            <StatTile label="Acknowledged" value={acked.toLocaleString()} />
            <StatTile label="Assigned partitions" value={running ? `${assignment.length} / ${topicMeta?.partitions ?? '–'}` : '–'} />
            <StatTile label="Group lag" value={groupStatus ? <LagBadge lag={groupStatus.totalLag} /> : '–'} note={groupStatus ? `${groupStatus.members} live member${groupStatus.members === 1 ? '' : 's'}` : undefined} />
          </div>

          {topicMeta && (
            <Card title="Partition assignment" subtitle="Highlighted partitions are owned by this browser; the rest by other members (or nobody)">
              <div className="assign-grid">
                {Array.from({ length: topicMeta.partitions }, (_, p) => {
                  const owner = groupStatus?.partitions.find((x) => x.partition === p)
                  return (
                    <div key={p} className={`assign-cell ${mine.has(p) ? 'mine' : ''}`} title={owner?.live ? `Owned by ${owner.instanceId}` : 'Unassigned'}>
                      <div>P{p}</div>
                      <div className="small" style={{ fontWeight: 400 }}>
                        {mine.has(p) ? 'this tab' : owner?.live ? <span className="mono">{owner.instanceId}</span> : <span className="faint">–</span>}
                      </div>
                    </div>
                  )
                })}
              </div>
            </Card>
          )}

          <Card
            pad={false}
            title="Messages"
            subtitle={`Newest first, last ${MAX_FEED} kept`}
            actions={
              <div className="row">
                <button className="btn sm" onClick={() => setPaused((p) => !p)} disabled={!running && !paused}>
                  {paused ? <><IconPlay size={14} /> Resume{buffer.current.length ? ` (${buffer.current.length})` : ''}</> : <><IconPause size={14} /> Pause view</>}
                </button>
                <button className="btn sm" onClick={() => setFeed([])}>Clear</button>
              </div>
            }
          >
            {feed.length === 0 ? (
              <Empty title={running ? 'Waiting for messages…' : 'Not consuming'}>
                {running ? <>Produce some from the <Link to={`/produce?topic=${topic}`}>Produce</Link> page.</> : 'Press Start consuming.'}
              </Empty>
            ) : (
              <div className="feed">
                {feed.map((m) => (
                  <div key={`${m.partition}:${m.offset}:${m.receivedAt}`} className={`feed-item ${Date.now() - m.receivedAt < 1500 ? 'fresh' : ''}`}>
                    <div className="small">
                      <div><span className="muted">P</span><b className="num">{m.partition}</b> <span className="muted">@</span><b className="num">{m.offset}</b></div>
                    </div>
                    <div className="small">
                      <div className="mono truncate" style={{ maxWidth: 150 }}>{m.key || <span className="faint">no key</span>}</div>
                      <div className="faint">{dateTime(m.timestamp)}</div>
                    </div>
                    <pre>{prettyJson(m.value).text}</pre>
                    <div>
                      {m.acked ? (
                        <span className="badge good"><IconCheck size={12} /> Acked</span>
                      ) : running && assignment.length > 0 && !mine.has(m.partition) ? (
                        <span className="badge" title="This partition moved to another member in a rebalance; it will redeliver the message">Revoked</span>
                      ) : (
                        <button className="btn sm" disabled={!running} onClick={() => ack(m)} title="Commit this offset (and everything before it on this partition)">Ack</button>
                      )}
                    </div>
                  </div>
                ))}
              </div>
            )}
          </Card>
        </div>
      )}
    </>
  )
}
