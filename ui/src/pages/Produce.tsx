import { Link, useSearchParams } from 'react-router-dom'
import { useOverview } from '../lib/hooks'
import { Card, Empty } from '../components/ui'
import ProducerPanel from '../components/ProducerPanel'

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
            <label className="row small">
              <span className="muted">Topic</span>
              <select style={{ width: 220 }} value={selected} onChange={(e) => setParams({ topic: e.target.value })}>
                {topics.map((t) => <option key={t.name} value={t.name}>{t.name} ({t.partitions} partitions)</option>)}
              </select>
            </label>
          }
        >
          {topic && <ProducerPanel key={topic.name} topic={topic.name} partitions={topic.partitions} />}
        </Card>
      )}
    </>
  )
}
