import { useEffect, useState } from 'react'
import { Link, useNavigate } from 'react-router-dom'
import { useQuery } from '@tanstack/react-query'
import { api } from '../lib/api'
import { useApp } from '../lib/app'
import { useOverview } from '../lib/hooks'
import { ago, compact } from '../lib/format'
import { Card, Empty, ErrorNotice, LagBadge, Progress, Segments, Skeleton, StatTile, StateBadge } from '../components/ui'
import { LineChart } from '../components/charts'
import { IconPlus } from '../components/icons'

// Kept at module level so the throughput history survives navigating away and back
const history: Record<string, { t: number; total: number }[]> = {}

export default function OverviewPage() {
  const { user, refreshMs } = useApp()
  const navigate = useNavigate()
  const overview = useOverview()
  const sessions = useQuery({ queryKey: ['sessions', user], queryFn: () => api.sessions(user), refetchInterval: refreshMs })
  const [, force] = useState(0)

  useEffect(() => {
    if (!overview.data) return
    const h = (history[user] ??= [])
    const now = overview.dataUpdatedAt
    if (h.length && h[h.length - 1].t === now) return
    h.push({ t: now, total: overview.data.messages })
    if (h.length > 61) h.shift()
    force((x) => x + 1)
  }, [overview.data, overview.dataUpdatedAt, user])

  const h = history[user] ?? []
  const rate = h.slice(1).map((p, i) => ({
    t: p.t,
    v: Math.max(0, (p.total - h[i].total) / Math.max(0.001, (p.t - h[i].t) / 1000)),
  }))
  const currentRate = rate.length ? rate[rate.length - 1].v : 0
  const o = overview.data
  const topics = o?.topicSummaries ?? []
  // Messages owed to consumer groups: each group must acknowledge every message of its topic
  const owed = topics.reduce((a, t) => a + t.messages * t.consumerGroups, 0)
  const lagOwed = topics.filter((t) => t.consumerGroups > 0).reduce((a, t) => a + t.totalLag, 0)
  const liveCount = sessions.data?.filter((x) => x.live).length ?? 0
  const sessionCount = sessions.data?.length ?? 0

  return (
    <>
      <div className="page-head">
        <div>
          <h1>Overview</h1>
          <p>Everything on the broker for user <b>{user}</b>.</p>
        </div>
        <div className="spacer" />
        <Link className="btn primary" to="/topics?create=1"><IconPlus /> New topic</Link>
      </div>

      <ErrorNotice error={overview.error} />

      <div className="tiles three">
        <StatTile label="Topics" value={o ? compact(o.topics) : '–'} info="Named streams you publish messages to and consume from"
          visual={o ? (() => {
            const consumed = topics.filter((t) => t.consumerGroups > 0).length
            return <Progress value={topics.length ? consumed / topics.length : 0}
              caption={topics.length ? `${consumed} of ${topics.length} with consumer groups` : 'No topics yet'} />
          })() : undefined} />
        <StatTile label="Partitions" value={o ? compact(o.partitions) : '–'} info="Total partitions across all topics; each is an ordered slice of a topic"
          visual={topics.length ? <Segments items={topics.map((t) => ({ label: t.name, value: t.partitions }))} /> : undefined} />
        <StatTile label="Messages stored" value={o ? compact(o.messages) : '–'} info="Messages currently retained across all topics"
          visual={topics.length ? <Segments items={topics.map((t) => ({ label: t.name, value: t.messages }))} /> : undefined} />
        <StatTile label="Consumer groups" value={o ? compact(o.consumerGroups) : '–'} info="Groups of consumers that share a topic's partitions and track offsets together"
          visual={o ? (o.consumerGroups ? <Segments items={topics.map((t) => ({ label: t.name, value: t.consumerGroups }))} />
            : <Progress value={0} caption="No consumer groups yet" />) : undefined} />
        <StatTile label="Live sessions" value={o ? compact(o.liveSessions) : '–'} info="Partition assignments with a recent heartbeat"
          visual={sessions.data ? <Progress value={sessionCount ? liveCount / sessionCount : 0}
            caption={sessionCount ? `${liveCount} of ${sessionCount} assignments live` : 'No consumers connected'} /> : undefined} />
        <StatTile label="Total consumer lag" value={o ? compact(o.totalLag) : '–'} info="Messages not yet acknowledged, summed across all consumer groups"
          badge={o && o.consumerGroups > 0 ? <LagBadge lag={o.totalLag} /> : undefined}
          visual={o ? <Progress value={owed ? 1 - lagOwed / owed : 0} tone={o.totalLag ? 'warning' : 'good'}
            caption={owed ? `${(owed - lagOwed).toLocaleString()} of ${owed.toLocaleString()} acknowledged` : 'No consumer groups yet'} /> : undefined} />
      </div>

      <div className="stack">
        <Card
          title="Ingestion rate"
          info={refreshMs ? `Messages per second, sampled every ${refreshMs / 1000}s while this page is open` : 'Turn on auto-refresh to sample the rate'}
          actions={<span className="num" style={{ fontSize: 20, fontWeight: 600 }}>{currentRate.toFixed(1)}<span className="muted small"> msg/s</span></span>}
        >
          {rate.length < 2 ? (
            <div className="muted small">Collecting samples…</div>
          ) : (
            <LineChart points={rate} height={140} label="Messages per second" format={(v) => `${v.toFixed(1)} msg/s`} />
          )}
        </Card>

        <Card title="Topics" info="Your busiest topics by message count. Click a topic to open it." pad={false}
          actions={<Link className="btn sm" to="/topics">All topics</Link>}>
          {overview.isLoading ? <Skeleton /> : !o?.topicSummaries.length ? (
            <Empty title="No topics yet" action={<Link className="btn primary" to="/topics?create=1"><IconPlus /> Create your first topic</Link>}>
              Topics hold your messages, split across partitions.
            </Empty>
          ) : (
            <div className="table-wrap">
              <table>
                <thead>
                  <tr>
                    <th>Topic</th>
                    <th className="num">Partitions</th>
                    <th className="num">Messages</th>
                    <th>Last message</th>
                    <th className="num">Groups</th>
                    <th>Consumer lag</th>
                  </tr>
                </thead>
                <tbody>
                  {[...o.topicSummaries].sort((a, b) => b.messages - a.messages).slice(0, 10).map((t) => (
                    <tr key={t.name} className="clickable" onClick={() => navigate(`/topics/${t.name}`)}>
                      <td><b>{t.name}</b></td>
                      <td className="num">{t.partitions}</td>
                      <td className="num">{t.messages.toLocaleString()}</td>
                      <td className="muted">{ago(t.latestTimestamp)}</td>
                      <td className="num">{t.consumerGroups}</td>
                      <td>{t.consumerGroups ? <LagBadge lag={t.totalLag} /> : <span className="faint">No groups</span>}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}
        </Card>

        <Card title="Live consumer sessions" info="Partition assignments held in the broker's memory right now" pad={false}>
          {!sessions.data?.length ? (
            <Empty title="No consumers connected">
              Start one from the <Link to="/live">Live consumer</Link> page, or connect a gRPC client.
            </Empty>
          ) : (
            <div className="table-wrap">
              <table>
                <thead>
                  <tr><th>Topic</th><th>Group</th><th className="num">Partition</th><th>Instance</th><th>Last heartbeat</th><th>Status</th></tr>
                </thead>
                <tbody>
                  {sessions.data.map((s) => (
                    <tr key={s.session}>
                      <td>{s.topic}</td>
                      <td>{s.consumerGroup}</td>
                      <td className="num">{s.partition}</td>
                      <td className="mono">{s.instanceId}</td>
                      <td className="muted">{ago(s.lastHeartbeat)}</td>
                      <td><StateBadge state={s.live ? 'LIVE' : 'EXPIRED'} /></td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}
        </Card>
      </div>
    </>
  )
}
