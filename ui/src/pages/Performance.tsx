import { useState } from 'react'
import { useSearchParams } from 'react-router-dom'
import { useQuery } from '@tanstack/react-query'
import { api, PerfRange, Performance, SeriesPoint } from '../lib/api'
import { useApp } from '../lib/app'
import { bytes, compact } from '../lib/format'
import { useOverview } from '../lib/hooks'
import { Card, ErrorNotice, Segmented, Skeleton, StatTile } from '../components/ui'
import { Select } from '../components/Select'
import { MultiLineChart, Sparkline } from '../components/charts'

const RANGES: { id: PerfRange; label: string }[] = [
  { id: '15m', label: '15 m' }, { id: '1h', label: '1 h' }, { id: '6h', label: '6 h' }, { id: '24h', label: '24 h' },
]
const RANGE_WORDS: Record<PerfRange, string> = { '15m': '15 minutes', '1h': 'hour', '6h': '6 hours', '24h': '24 hours' }

const C = {
  produced: 'var(--series-1)', delivered: 'var(--good)', p50: 'var(--good)', p95: 'var(--warning)', p99: 'var(--critical)',
  read: 'var(--series-2)', lag: 'var(--warning)',
}

const last = (s: SeriesPoint[]) => (s.length ? s[s.length - 1][1] : null)
const values = (s: SeriesPoint[]) => s.map((p) => p[1])
const avg = (s: SeriesPoint[]) => (s.length ? s.reduce((a, p) => a + p[1], 0) / s.length : 0)
const rate = (v: number) => (v < 10 ? v.toFixed(1) : compact(Math.round(v)))
const ms = (v: number) => (v < 10 ? v.toFixed(1) : Math.round(v).toString())

function Num({ value, unit }: { value: string; unit: string }) {
  return <>{value}<span className="tile-unit"> {unit}</span></>
}

export default function PerformancePage() {
  const { user, refreshMs } = useApp()
  const [range, setRange] = useState<PerfRange>('1h')
  // The topic lives in the URL (?topic=orders) so a filtered view can be shared or reloaded
  const [params, setParams] = useSearchParams()
  const topic = params.get('topic') ?? ''
  const topics = useOverview().data?.topicSummaries ?? []
  const setTopic = (t: string) => setParams(t ? { topic: t } : {}, { replace: true })
  // Prometheus samples every few seconds; polling faster than 15 s only repeats the same answer
  const q = useQuery({
    queryKey: ['performance', user, range, topic],
    queryFn: () => api.performance(user, range, topic || undefined),
    refetchInterval: refreshMs ? Math.max(refreshMs, 15000) : false,
    placeholderData: (prev) => prev,
  })
  const p = q.data

  return (
    <>
      <div className="page-head">
        <div>
          <h1>Performance</h1>
          <p>Throughput and latency for {topic ? <>topic <b>{topic}</b> of </> : null}user <b>{user}</b>, from the broker's Prometheus history.</p>
        </div>
        <div className="spacer" />
        <Select ariaLabel="Topic" size="sm" width={220} value={topic}
          onChange={setTopic}
          options={[
            { value: '', label: 'All topics', meta: `${topics.length} topic${topics.length === 1 ? '' : 's'}` },
            ...topics.map((t) => ({ value: t.name, label: t.name, meta: `${t.partitions} partition${t.partitions === 1 ? '' : 's'}` })),
          ]} />
        <Segmented options={RANGES} value={range} onChange={setRange} />
      </div>

      <ErrorNotice error={q.error} />

      {!p ? <Card><Skeleton rows={6} /></Card> : !p.available ? (
        <Card title="Performance history is unavailable">
          <p className="muted" style={{ margin: 0 }}>{p.message}</p>
        </Card>
      ) : <Body p={p} range={range} />}
    </>
  )
}

function Body({ p, range }: { p: Performance; range: PerfRange }) {
  const now = Math.floor(Date.now() / 1000)
  const from = now - { '15m': 900, '1h': 3600, '6h': 21600, '24h': 86400 }[range]
  const produced = last(p.produced), delivered = last(p.delivered)
  const p95 = last(p.ingestP95), read95 = last(p.readP95)
  const change = p.producedPrevious > 0 ? (p.producedTotal - p.producedPrevious) / p.producedPrevious : null
  const avgProduced = avg(p.produced), avgDelivered = avg(p.delivered)

  return (
    <div className="stack">
      <div className="tiles">
        <StatTile label="Produced" info="Messages written to your topics per second"
          value={produced === null ? '–' : <Num value={rate(produced)} unit="msg/s" />}
          visual={<Sparkline points={values(p.produced)} color={C.produced} />}
          note={change === null ? `${compact(Math.round(p.producedTotal))} in the last ${RANGE_WORDS[range]}`
            : `${change >= 0 ? '+' : ''}${Math.round(change * 100)}% vs the previous ${RANGE_WORDS[range]}`} />
        <StatTile label="Delivered" info="Messages sent to your consumers per second, redeliveries included"
          value={delivered === null ? '–' : <Num value={rate(delivered)} unit="msg/s" />}
          visual={<Sparkline points={values(p.delivered)} color={C.delivered} />}
          note={avgProduced > 0 ? `${Math.round((avgDelivered / avgProduced) * 100)}% of produced, on average` : 'Nothing produced in this range'} />
        <StatTile label="Ingest latency p95" info="95% of produce requests finished faster than this, end to end inside the broker"
          value={p95 === null ? '–' : <Num value={ms(p95)} unit="ms" />}
          visual={<Sparkline points={values(p.ingestP95)} color={C.p95} />}
          note={p95 === null ? 'No produce requests in this range'
            : `p50 ${ms(last(p.ingestP50) ?? 0)} ms · p99 ${ms(last(p.ingestP99) ?? 0)} ms`} />
        <StatTile label="Read latency p95" info="Time to read one batch for a listen heartbeat: the session check and the database read"
          value={read95 === null ? '–' : <Num value={ms(read95)} unit="ms" />}
          visual={<Sparkline points={values(p.readP95)} color={C.read} />}
          note={read95 === null ? 'No listen heartbeats in this range' : 'per listen heartbeat'} />
      </div>

      <div className="perf-grid">
        <Card title="Throughput" subtitle="Messages per second">
          <MultiLineChart label="Messages produced and delivered per second" from={from} to={now} format={(v) => `${rate(v)} msg/s`}
            series={[
              { label: 'Produced', color: C.produced, points: p.produced, area: true },
              { label: 'Delivered', color: C.delivered, points: p.delivered, area: true },
            ]} />
        </Card>
        <Card title="Ingest latency" subtitle="Per produce request">
          {p.ingestP50.length < 2 ? <Quiet>No produce requests in this range</Quiet> : (
            <MultiLineChart label="Ingest latency percentiles in milliseconds" from={from} to={now} format={(v) => `${ms(v)} ms`}
              series={[
                { label: 'p50', color: C.p50, points: p.ingestP50 },
                { label: 'p95', color: C.p95, points: p.ingestP95 },
                { label: 'p99', color: C.p99, points: p.ingestP99, dashed: true },
              ]} />
          )}
        </Card>
        <Card title="Consumer lag" subtitle={p.topic ? `This topic's groups, messages behind` : 'All your groups, messages behind'}>
          <MultiLineChart label="Consumer lag in messages" from={from} to={now} format={(v) => `${compact(Math.round(v))} messages`}
            series={[{ label: 'Lag', color: C.lag, points: p.lag, area: true }]} />
        </Card>
        <Card title="Errors" subtitle={`Last ${RANGE_WORDS[range]}`}>
          <div className="perf-errors">
            {p.errors.map((e) => (
              <div key={e.key} className="perf-error">
                <span className="muted">{e.label}</span>
                <b className={e.total >= 0.5 ? 'warn' : 'ok'}>{Math.round(e.total).toLocaleString()}</b>
                <Sparkline points={values(e.points)} color={e.total >= 0.5 ? 'var(--warning)' : 'var(--good)'} height={22} />
              </div>
            ))}
          </div>
          {p.topic && <p className="faint small" style={{ margin: '14px 0 0' }}>
            Calls with an unknown or expired session can't be tied to a topic, so they are counted only under All topics.
          </p>}
        </Card>
      </div>

      {p.broker && <BrokerCard b={p.broker} />}
    </div>
  )
}

function BrokerCard({ b }: { b: NonNullable<Performance['broker']> }) {
  const cpu = last(b.cpu), heap = last(b.heapUsed), db = last(b.dbActive), grpc = last(b.grpcOpen)
  return (
    <Card title="Broker health" info="The whole broker, shared by every tenant. Shown only to the ADMIN tenant."
      actions={<span className="badge warning">ADMIN only</span>}>
      <div className="perf-health">
        <Health label="CPU" value={cpu === null ? '–' : `${Math.round(cpu)}`} unit="%" points={b.cpu} color={C.produced}
          note={b.cores ? `${b.cores} cores` : ''} />
        <Health label="Heap used" value={heap === null ? '–' : bytes(heap)} unit="" points={b.heapUsed} color={C.read}
          note={b.heapMax ? `of ${bytes(b.heapMax)}` : ''} />
        <Health label="DB connections" value={db === null ? '–' : `${Math.round(db)} / ${Math.round(b.dbMax)}`} unit="" points={b.dbActive} color={C.delivered}
          note={`${Math.round(b.dbPending)} waiting · acquire ${b.acquireMs.toFixed(1)} ms`} />
        <Health label="Open gRPC calls" value={grpc === null ? '–' : `${Math.round(grpc)}`} unit="" points={b.grpcOpen} color={C.p95}
          note="listen and ack streams included" />
      </div>
    </Card>
  )
}

function Health({ label, value, unit, points, color, note }: {
  label: string; value: string; unit: string; points: SeriesPoint[]; color: string; note: string
}) {
  return (
    <div className="perf-health-item">
      <span className="muted small">{label}</span>
      <span className="perf-health-value">{value}{unit && <span className="tile-unit"> {unit}</span>}</span>
      <Sparkline points={values(points)} color={color} height={24} />
      <span className="faint small">{note}</span>
    </div>
  )
}

function Quiet({ children }: { children: string }) {
  return <div className="muted small" style={{ padding: '40px 0', textAlign: 'center' }}>{children}</div>
}
