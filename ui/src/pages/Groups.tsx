import { Link } from 'react-router-dom'
import { useQueries, useQuery } from '@tanstack/react-query'
import { api } from '../lib/api'
import { useApp } from '../lib/app'
import { useOverview } from '../lib/hooks'
import { ago } from '../lib/format'
import { Card, Empty, ErrorNotice, Skeleton, StatTile, StateBadge } from '../components/ui'
import { GroupTable } from '../components/GroupPanel'

export default function GroupsPage() {
  const { user, refreshMs } = useApp()
  const overview = useOverview()
  const topics = (overview.data?.topicSummaries ?? []).filter((t) => t.consumerGroups > 0).map((t) => t.name)
  const results = useQueries({
    queries: topics.map((topic) => ({
      queryKey: ['groups', user, topic],
      queryFn: () => api.groups(user, topic),
      refetchInterval: refreshMs,
    })),
  })
  const sessions = useQuery({ queryKey: ['sessions', user], queryFn: () => api.sessions(user), refetchInterval: refreshMs })
  const groups = results.flatMap((r) => r.data ?? [])
  const loading = overview.isLoading || results.some((r) => r.isLoading)

  return (
    <>
      <div className="page-head">
        <div>
          <h1>Consumer groups</h1>
          <p>Committed offsets, lag and live partition assignments for every group.</p>
        </div>
      </div>

      <div className="tiles">
        <StatTile label="Groups" value={groups.length} />
        <StatTile label="Active" value={groups.filter((g) => g.state === 'ACTIVE').length} />
        <StatTile label="Rebalancing" value={groups.filter((g) => g.state === 'REBALANCING').length} />
        <StatTile label="Total lag" value={groups.reduce((a, g) => a + g.totalLag, 0).toLocaleString()} />
      </div>

      <div className="stack">
        <Card pad={false} title="All groups" subtitle="Expand a group for lag per partition and its members">
          <ErrorNotice error={overview.error} />
          {loading ? <Skeleton /> : groups.length === 0 ? (
            <Empty title="No consumer groups yet">Create one from a topic's <b>Consumer groups</b> tab.</Empty>
          ) : (
            <GroupTable groups={groups} showTopic />
          )}
        </Card>

        <Card pad={false} title="Sessions" subtitle="One session per assigned partition. A session expires when heartbeats stop.">
          {!sessions.data?.length ? (
            <Empty title="No sessions">Nothing is connected. Try the <Link to="/live">Live consumer</Link>.</Empty>
          ) : (
            <div className="table-wrap">
              <table>
                <thead>
                  <tr><th>Topic</th><th>Group</th><th className="num">Partition</th><th>Instance</th><th>Session</th><th className="num">Offset</th><th>Heartbeat</th><th className="num">Timeout</th><th>Status</th></tr>
                </thead>
                <tbody>
                  {sessions.data.map((s) => (
                    <tr key={s.session}>
                      <td>{s.topic}</td>
                      <td>{s.consumerGroup}</td>
                      <td className="num">{s.partition}</td>
                      <td className="mono">{s.instanceId}</td>
                      <td className="mono small faint">{s.session.slice(0, 8)}…</td>
                      <td className="num">{s.offset}</td>
                      <td className="muted">{ago(s.lastHeartbeat)}</td>
                      <td className="num">{s.timeoutSeconds}s</td>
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
