import { useEffect } from 'react'
import { CONSOLE_PATH, SiteFooter, SiteHeader } from '../components/SiteChrome'
import LandingBackground from '../components/LandingBackground'
import {
  IconDocs, IconGroups, IconLive, IconOverview, IconProduce, IconTopics, IconUser,
} from '../components/icons'


const FEATURES = [
  {
    icon: <IconProduce size={18} />,
    title: 'Produce over REST',
    body: 'POST a JSON array of messages and get a 202. Each key is hashed to a partition, so messages with the same key stay in order.',
  },
  {
    icon: <IconTopics size={18} />,
    title: 'Partitions in PostgreSQL',
    body: 'Every partition is a TimescaleDB hypertable. Your messages are ordinary rows that you can query, join and back up with tools you already know.',
  },
  {
    icon: <IconGroups size={18} />,
    title: 'Consumer groups over gRPC',
    body: 'Instances join a group, get partitions assigned and rebalanced, and commit offsets as they acknowledge. Delivery is at-least-once.',
  },
  {
    icon: <IconLive size={18} />,
    title: 'A console for every stream',
    body: 'Create topics, send test messages, browse partitions, watch consumer lag and run a live consumer, all from the browser.',
  },
  {
    icon: <IconUser size={18} />,
    title: 'Tenants kept apart',
    body: 'Each tenant has its own topics, its own storage schema and a client secret that is checked when producing and when consuming.',
  },
  {
    icon: <IconOverview size={18} />,
    title: 'Metrics included',
    body: 'The broker exports Prometheus metrics, and the local setup ships with Prometheus and Grafana ready to use.',
  },
]

/** Public home page. Everything here leads to the console at {@link CONSOLE_PATH}. */
export default function LandingPage() {
  useEffect(() => {
    document.title = 'Streamgres: event streaming on PostgreSQL'
  }, [])

  return (
    <div className="ld ld-has-bg">
      <LandingBackground />
      <SiteHeader onLanding />

      <main>
        <section className="ld-hero">
          <div className="ld-wrap ld-hero-grid">
            <div>
              <div className="ld-eyebrow">Own your event streaming</div>
              <h1 className="ld-title">Kafka on the Postgres</h1>
              <p className="ld-lede">
                Streamgres keeps your event streams in the database you already run. Produce over REST,
                consume over gRPC with consumer groups, and manage everything from a web console.
              </p>
              <div className="ld-ctas">
                <a className="btn primary ld-btn-lg" href={CONSOLE_PATH}>Open the console <span aria-hidden>→</span></a>
                <a className="btn ld-btn-lg" href="/docs/"><IconDocs size={16} /> Read the docs</a>
              </div>
              <p className="ld-note">
                Sign in, or create a tenant from the console sign-in page. It takes a few seconds.
              </p>
            </div>
            <FlowDiagram />
          </div>
        </section>

        <section id="features" className="ld-section">
          <div className="ld-wrap">
            <h2 className="ld-h2">Everything a stream needs, in one small broker</h2>
            <p className="ld-sub">No client libraries to install and little to configure.</p>
            <div className="ld-features">
              {FEATURES.map((f) => (
                <div key={f.title} className="ld-feature">
                  <div className="ld-feature-icon">{f.icon}</div>
                  <h3>{f.title}</h3>
                  <p>{f.body}</p>
                </div>
              ))}
            </div>
          </div>
        </section>

        <section className="ld-section">
          <div className="ld-wrap">
            <div className="ld-final">
              <div>
                <h2 className="ld-h2" style={{ marginBottom: 6 }}>Your streams are one click away</h2>
                <p className="ld-sub" style={{ margin: 0 }}>
                  Sign in, or create a tenant and your first topic.
                </p>
              </div>
              <a className="btn primary ld-btn-lg" href={CONSOLE_PATH}>Open the console <span aria-hidden>→</span></a>
            </div>
          </div>
        </section>
      </main>

      <SiteFooter />
    </div>
  )
}

const LANES = [
  { partition: 0, y: 100, messages: 6, acked: 4, worker: 1 },
  { partition: 1, y: 174, messages: 8, acked: 5, worker: 2 },
  { partition: 2, y: 248, messages: 5, acked: 5, worker: 1 },
]
const LANE_X = 150
const LANE_W = 236
const CHIP = 22
const CHIP_GAP = 5

/**
 * A topic seen live: a producer feeding three partition logs, each with its committed offset and lag,
 * read by a two-worker consumer group (partitions dealt out round-robin, as the broker does).
 */
function FlowDiagram() {
  return (
    <div className="ld-diagram card" aria-hidden>
      <svg viewBox="0 0 520 312" role="presentation">
        {/* window chrome */}
        <rect x="0" y="0" width="520" height="38" className="ld-d-bar" />
        <line x1="0" y1="38" x2="520" y2="38" className="ld-d-rule" />
        {[18, 34, 50].map((x) => <circle key={x} cx={x} cy="19" r="4.5" className="ld-d-dot" />)}
        <text x="72" y="23" className="ld-d-mono ld-d-start">topic <tspan className="ld-d-strong">orders</tspan> · 3 partitions</text>
        <circle cx="462" cy="19" r="4" className="ld-d-live" />
        <text x="472" y="23" className="ld-d-mono ld-d-start">live</text>

        {/* producer */}
        <rect x="18" y="146" width="100" height="56" rx="10" className="ld-d-node" />
        <text x="68" y="170" className="ld-d-label">Producer</text>
        <text x="68" y="187" className="ld-d-mono">POST /ingest</text>
        {LANES.map((l) => (
          <path key={l.partition} d={`M118 174 C 134 174, 132 ${l.y}, ${LANE_X - 4} ${l.y}`} className="ld-d-flow" />
        ))}

        {/* partition logs */}
        {LANES.map((l) => {
          const lag = l.messages - l.acked
          return (
            <g key={l.partition}>
              <text x={LANE_X} y={l.y - 26} className="ld-d-mono ld-d-start">partition {l.partition}</text>
              <text x={LANE_X + LANE_W} y={l.y - 26} className={`ld-d-mono ld-d-end ${lag ? '' : 'ld-d-ok'}`}>
                {lag ? `lag ${lag}` : 'up to date'}
              </text>
              <rect x={LANE_X} y={l.y - 17} width={LANE_W} height="34" rx="8" className="ld-d-lane" />
              {Array.from({ length: l.messages }, (_, m) => {
                const x = LANE_X + 6 + m * (CHIP + CHIP_GAP)
                const newest = m === l.messages - 1
                return (
                  <g key={m} className={newest ? 'ld-d-new' : undefined} style={newest ? { animationDelay: `${l.partition * 0.9}s` } : undefined}>
                    <rect x={x} y={l.y - 11} width={CHIP} height="22" rx="5" className={m < l.acked ? 'ld-d-acked' : 'ld-d-waiting'} />
                    <text x={x + CHIP / 2} y={l.y + 4} className={`ld-d-num ${m < l.acked ? '' : 'on'}`}>{m + 1}</text>
                  </g>
                )
              })}
              <path d={`M${LANE_X + LANE_W} ${l.y}H${408}`} className="ld-d-link" markerEnd="url(#ld-arrow)" />
            </g>
          )
        })}

        {/* consumer group */}
        <rect x="412" y="66" width="94" height="214" rx="12" className="ld-d-group" />
        <text x="459" y="88" className="ld-d-label">Group</text>
        <text x="459" y="104" className="ld-d-mono">billing</text>
        {[1, 2].map((w, i) => (
          <g key={w}>
            <rect x="422" y={122 + i * 74} width="74" height="56" rx="8" className="ld-d-node" />
            <text x="459" y={145 + i * 74} className="ld-d-label ld-d-small">worker {w}</text>
            <text x="459" y={162 + i * 74} className="ld-d-mono">
              {LANES.filter((l) => l.worker === w).map((l) => `p${l.partition}`).join(' · ')}
            </text>
          </g>
        ))}

        {/* legend */}
        <rect x={LANE_X} y="285" width="10" height="10" rx="3" className="ld-d-acked" />
        <text x={LANE_X + 16} y="294" className="ld-d-mono ld-d-start">acknowledged</text>
        <rect x={LANE_X + 112} y="285" width="10" height="10" rx="3" className="ld-d-waiting" />
        <text x={LANE_X + 128} y="294" className="ld-d-mono ld-d-start">awaiting ack</text>

        <defs>
          <marker id="ld-arrow" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse">
            <path d="M0 0L10 5L0 10z" className="ld-d-head" />
          </marker>
        </defs>
      </svg>
    </div>
  )
}
