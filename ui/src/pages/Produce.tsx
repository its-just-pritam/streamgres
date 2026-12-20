import { Link, useSearchParams } from 'react-router-dom'
import { useOverview } from '../lib/hooks'
import { Card, Empty } from '../components/ui'
import ProducerPanel from '../components/ProducerPanel'
import { Select } from '../components/Select'
import { compact } from '../lib/format'

export default function ProducePage() {
  const overview = useOverview()
  const [params, setParams] = useSearchParams()
  const topics = overview.data?.topicSummaries ?? []
  const selected = params.get('topic') ?? topics[0]?.name ?? ''
  const topic = topics.find((t) => t.name === selected)

  return (
    <>
      <div className="page-head">
        <div>
          <h1>Produce</h1>
          <p>Send messages to a topic over the REST ingest API.</p>
        </div>
      </div>
      {!overview.isLoading && topics.length === 0 ? (
        <Card><Empty title="No topics to produce to" action={<Link className="btn primary" to="/topics?create=1">Create a topic</Link>} /></Card>
      ) : (
        <Card
          title="Message"
          actions={
            <div className="row small">
              <span className="muted" id="produce-topic">Topic</span>
              <Select labelledBy="produce-topic" width={280} size="sm" value={selected} onChange={(v) => setParams({ topic: v })}
                options={topics.map((t) => ({
                  value: t.name,
                  label: t.name,
                  meta: `${t.partitions} partition${t.partitions === 1 ? '' : 's'} · ${compact(t.messages)} messages`,
                }))} />
            </div>
          }
        >
          {topic && <ProducerPanel key={topic.name} topic={topic.name} partitions={topic.partitions} />}
        </Card>
      )}
    </>
  )
}
