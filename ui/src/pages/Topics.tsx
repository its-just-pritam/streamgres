import { useState } from 'react'
import { useNavigate, useSearchParams } from 'react-router-dom'
import { useOverview } from '../lib/hooks'
import { ago } from '../lib/format'
import { Card, Empty, ErrorNotice, LagBadge, Skeleton } from '../components/ui'
import { IconPlus } from '../components/icons'
import CreateTopicModal from '../components/CreateTopicModal'

export default function TopicsPage() {
  const navigate = useNavigate()
  const [params, setParams] = useSearchParams()
  const [query, setQuery] = useState('')
  const overview = useOverview()
  const creating = params.get('create') === '1'
  const topics = (overview.data?.topicSummaries ?? []).filter(
    (t) => t.name.toLowerCase().includes(query.toLowerCase()) || t.tags.some((tag) => tag.toLowerCase().includes(query.toLowerCase())),
  )

  return (
    <>
      <div className="page-head">
        <div>
          <h1>Topics</h1>
          <p>Each partition is a TimescaleDB hypertable; messages are spread across partitions by key.</p>
        </div>
        <div className="spacer" />
        <button className="btn primary" onClick={() => setParams({ create: '1' })}><IconPlus /> New topic</button>
      </div>

      <ErrorNotice error={overview.error} />

      <Card
        pad={false}
        title={`${overview.data?.topics ?? 0} topics`}
        actions={<input style={{ width: 260 }} placeholder="Search by name or tag" value={query} onChange={(e) => setQuery(e.target.value)} />}
      >
        {overview.isLoading ? <Skeleton rows={4} /> : topics.length === 0 ? (
          query ? <Empty title="No matching topics" /> : (
            <Empty title="No topics yet" action={<button className="btn primary" onClick={() => setParams({ create: '1' })}><IconPlus /> New topic</button>}>
              Create a topic to start producing messages.
            </Empty>
          )
        ) : (
          <div className="table-wrap">
            <table>
              <thead>
                <tr>
                  <th>Name</th>
                  <th>Type</th>
                  <th className="num">Partitions</th>
                  <th className="num">Messages</th>
                  <th className="num">Retention</th>
                  <th>Last message</th>
                  <th className="num">Groups</th>
                  <th>Consumer lag</th>
                  <th>Created</th>
                </tr>
              </thead>
              <tbody>
                {topics.map((t) => (
                  <tr key={t.name} className="clickable" onClick={() => navigate(`/topics/${t.name}`)}>
                    <td>
                      <div className="row">
                        <b>{t.name}</b>
                        {t.tags.map((tag) => <span key={tag} className="tag">{tag}</span>)}
                      </div>
                      {t.description && <div className="small muted truncate">{t.description}</div>}
                    </td>
                    <td><span className="badge">{t.type}</span></td>
                    <td className="num">{t.partitions}</td>
                    <td className="num">{t.messages.toLocaleString()}</td>
                    <td className="num">{t.retentionHours ?? '–'}h</td>
                    <td className="muted">{ago(t.latestTimestamp)}</td>
                    <td className="num">{t.consumerGroups}</td>
                    <td>{t.consumerGroups ? <LagBadge lag={t.totalLag} /> : <span className="faint">–</span>}</td>
                    <td className="muted">{ago(t.createdAt)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </Card>

      {creating && (
        <CreateTopicModal
          onClose={() => setParams({})}
          onCreated={(name) => navigate(`/topics/${name}`)}
        />
      )}
    </>
  )
}
