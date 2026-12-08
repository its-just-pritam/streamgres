import { useEffect, useMemo, useRef, useState } from 'react'
import { useQueryClient } from '@tanstack/react-query'
import { api, curl, ProduceMessage } from '../lib/api'
import { useApp } from '../lib/app'
import { CurlPreview, ErrorNotice, Segmented } from './ui'
import { IconPlus, IconProduce, IconStop, IconX } from './icons'

type Mode = 'single' | 'batch' | 'generate'
interface SendLog { at: number; count: number; ok: boolean; detail: string }

const SAMPLE_BATCH = `[
  { "messageKey": "user-1", "message": "{\\"event\\":\\"signup\\"}" },
  { "messageKey": "user-2", "message": "{\\"event\\":\\"login\\"}", "headers": { "source": "web" } }
]`

/** Fill a template: {i} is the message number, {i%N} cycles over N, {uuid}, {now}, {rand} */
function fill(template: string, i: number): string {
  return template
    .replace(/\{i%(\d+)\}/g, (_, n) => String(i % Number(n)))
    .replace(/\{i\}/g, String(i))
    .replace(/\{uuid\}/g, () => crypto.randomUUID())
    .replace(/\{now\}/g, () => new Date().toISOString())
    .replace(/\{rand\}/g, () => String(Math.floor(Math.random() * 1000)))
}

export default function ProducerPanel({ topic, partitions }: { topic: string; partitions?: number }) {
  const { user, toast } = useApp()
  const qc = useQueryClient()
  const [mode, setMode] = useState<Mode>('single')
  const [log, setLog] = useState<SendLog[]>([])
  const [error, setError] = useState<unknown>(null)
  const [busy, setBusy] = useState(false)

  // single
  const [key, setKey] = useState('')
  const [value, setValue] = useState('{\n  "event": "hello"\n}')
  const [headers, setHeaders] = useState<{ k: string; v: string }[]>([])
  const [timestamp, setTimestamp] = useState('')
  const [keyPartition, setKeyPartition] = useState<number | null>(null)

  // batch
  const [batch, setBatch] = useState(SAMPLE_BATCH)

  // generate
  const [genCount, setGenCount] = useState(100)
  const [genBatch, setGenBatch] = useState(50)
  const [genKey, setGenKey] = useState('user-{i%10}')
  const [genValue, setGenValue] = useState('{"seq": {i}, "id": "{uuid}", "at": "{now}"}')
  const [progress, setProgress] = useState<{ sent: number; total: number } | null>(null)
  const cancel = useRef(false)

  useEffect(() => {
    if (!key) { setKeyPartition(null); return }
    const h = setTimeout(() => {
      api.partitionFor(user, topic, key).then((r) => setKeyPartition(r.partition)).catch(() => setKeyPartition(null))
    }, 250)
    return () => clearTimeout(h)
  }, [key, topic, user])

  const single: ProduceMessage = useMemo(() => {
    const h = Object.fromEntries(headers.filter((x) => x.k).map((x) => [x.k, x.v]))
    return {
      ...(key && { messageKey: key }),
      message: value,
      ...(Object.keys(h).length && { headers: h }),
      ...(timestamp && { timestamp: new Date(timestamp).toISOString() }),
    }
  }, [key, value, headers, timestamp])

  let batchParsed: ProduceMessage[] | null = null
  let batchError = ''
  if (mode === 'batch') {
    try {
      const parsed = JSON.parse(batch)
      if (!Array.isArray(parsed)) throw new Error('Expected a JSON array of messages')
      if (parsed.some((m) => typeof m?.message !== 'string' || !m.message)) throw new Error('Every item needs a non-empty "message" string')
      batchParsed = parsed
    } catch (e) {
      batchError = (e as Error).message
    }
  }

  const record = (entry: SendLog) => setLog((l) => [entry, ...l].slice(0, 8))
  const refresh = () => {
    qc.invalidateQueries({ queryKey: ['overview'] })
    qc.invalidateQueries({ queryKey: ['topic-stats'] })
    qc.invalidateQueries({ queryKey: ['messages'] })
  }

  async function send(messages: ProduceMessage[]) {
    setError(null)
    setBusy(true)
    try {
      await api.produce(user, topic, messages)
      record({ at: Date.now(), count: messages.length, ok: true, detail: messages.length === 1 ? (messages[0].messageKey ?? 'no key') : `${messages.length} messages` })
      toast('good', `Sent ${messages.length} message${messages.length > 1 ? 's' : ''} to ${topic}`)
      refresh()
    } catch (e) {
      setError(e)
      record({ at: Date.now(), count: messages.length, ok: false, detail: (e as Error).message })
    } finally {
      setBusy(false)
    }
  }

  async function generate() {
    setError(null)
    setBusy(true)
    cancel.current = false
    const started = performance.now()
    let sent = 0
    setProgress({ sent: 0, total: genCount })
    try {
      while (sent < genCount && !cancel.current) {
        const n = Math.min(genBatch, genCount - sent)
        const chunk = Array.from({ length: n }, (_, j) => {
          const i = sent + j
          const k = fill(genKey, i)
          return { ...(k && { messageKey: k }), message: fill(genValue, i) }
        })
        await api.produce(user, topic, chunk)
        sent += n
        setProgress({ sent, total: genCount })
      }
      const secs = (performance.now() - started) / 1000
      record({ at: Date.now(), count: sent, ok: true, detail: `generated in ${secs.toFixed(1)}s (${Math.round(sent / secs)} msg/s)` })
      toast('good', `Generated ${sent} messages`, `${Math.round(sent / secs)} msg/s`)
    } catch (e) {
      setError(e)
      record({ at: Date.now(), count: sent, ok: false, detail: (e as Error).message })
    } finally {
      setBusy(false)
      setProgress(null)
      refresh()
    }
  }

  const formatValue = () => {
    try { setValue(JSON.stringify(JSON.parse(value), null, 2)) } catch { /* not JSON, leave it */ }
  }

  const curlBody = mode === 'single' ? [single] : mode === 'batch' ? (batchParsed ?? []) : [{ messageKey: fill(genKey, 0), message: fill(genValue, 0) }]

  return (
    <div className="stack">
      <div className="row wrap">
        <Segmented<Mode>
          value={mode}
          onChange={setMode}
          options={[
            { id: 'single', label: 'Single message' },
            { id: 'batch', label: 'Batch (JSON)' },
            { id: 'generate', label: 'Generate test data' },
          ]}
        />
      </div>

      <ErrorNotice error={error} />

      {mode === 'single' && (
        <>
          <div className="form-grid">
            <label className="field">
              <span>Key</span>
              <input placeholder="Optional. Same key → same partition" value={key} onChange={(e) => setKey(e.target.value)} />
              <span className="hint">
                {key
                  ? keyPartition !== null ? <>Goes to partition <b>{keyPartition}</b>{partitions ? ` of ${partitions}` : ''}</> : 'Working out the partition…'
                  : 'Without a key, a random partition is picked.'}
              </span>
            </label>
            <label className="field">
              <span>Timestamp</span>
              <input type="datetime-local" step={1} value={timestamp} onChange={(e) => setTimestamp(e.target.value)} />
              <span className="hint">Optional. Defaults to now.</span>
            </label>
          </div>
          <label className="field">
            <span className="row">Value <span className="spacer" /><button type="button" className="btn ghost sm" onClick={formatValue}>Format JSON</button></span>
            <textarea rows={8} value={value} onChange={(e) => setValue(e.target.value)} />
          </label>
          <div className="field">
            <span>Headers</span>
            {headers.map((h, i) => (
              <div key={i} className="row">
                <input placeholder="name" value={h.k} onChange={(e) => setHeaders(headers.map((x, j) => (j === i ? { ...x, k: e.target.value } : x)))} />
                <input placeholder="value" value={h.v} onChange={(e) => setHeaders(headers.map((x, j) => (j === i ? { ...x, v: e.target.value } : x)))} />
                <button className="btn ghost icon" onClick={() => setHeaders(headers.filter((_, j) => j !== i))} aria-label="Remove header"><IconX /></button>
              </div>
            ))}
            <div><button className="btn sm" onClick={() => setHeaders([...headers, { k: '', v: '' }])}><IconPlus size={14} /> Add header</button></div>
          </div>
          <div className="row">
            <button className="btn primary" disabled={busy || !value.trim()} onClick={() => send([single])}>
              <IconProduce /> {busy ? 'Sending…' : 'Send message'}
            </button>
          </div>
        </>
      )}

      {mode === 'batch' && (
        <>
          <label className="field">
            <span>Messages: a JSON array, the same body the ingest API takes</span>
            <textarea rows={12} value={batch} onChange={(e) => setBatch(e.target.value)} />
            {batchError ? <span className="err">{batchError}</span> : <span className="hint">{batchParsed?.length} messages ready. Fields: messageKey, message, headers, timestamp.</span>}
          </label>
          <div className="row">
            <button className="btn primary" disabled={busy || !batchParsed?.length} onClick={() => batchParsed && send(batchParsed)}>
              <IconProduce /> {busy ? 'Sending…' : `Send ${batchParsed?.length ?? 0} messages`}
            </button>
          </div>
        </>
      )}

      {mode === 'generate' && (
        <>
          <div className="form-grid">
            <label className="field"><span>Messages</span><input type="number" min={1} max={100000} value={genCount} onChange={(e) => setGenCount(Number(e.target.value))} /></label>
            <label className="field"><span>Per request</span><input type="number" min={1} max={1000} value={genBatch} onChange={(e) => setGenBatch(Number(e.target.value))} /></label>
            <label className="field">
              <span>Key template</span>
              <input value={genKey} onChange={(e) => setGenKey(e.target.value)} />
              <span className="hint">Empty for no key</span>
            </label>
          </div>
          <label className="field">
            <span>Value template</span>
            <textarea rows={3} value={genValue} onChange={(e) => setGenValue(e.target.value)} />
            <span className="hint">
              Placeholders: <code>{'{i}'}</code> message number, <code>{'{i%10}'}</code> cycles 0–9, <code>{'{uuid}'}</code>, <code>{'{now}'}</code>, <code>{'{rand}'}</code>.
              Example: <code>{fill(genValue, 0)}</code>
            </span>
          </label>
          <div className="row">
            {progress ? (
              <>
                <button className="btn danger" onClick={() => (cancel.current = true)}><IconStop /> Stop</button>
                <span className="muted num">{progress.sent.toLocaleString()} / {progress.total.toLocaleString()}</span>
                <div style={{ flex: 1, maxWidth: 320, height: 8, background: 'var(--accent-soft)', borderRadius: 4 }}>
                  <div style={{ width: `${(progress.sent / progress.total) * 100}%`, height: '100%', background: 'var(--accent)', borderRadius: 4 }} />
                </div>
              </>
            ) : (
              <button className="btn primary" disabled={busy || genCount < 1 || genBatch < 1} onClick={generate}>
                <IconProduce /> Generate {genCount.toLocaleString()} messages
              </button>
            )}
          </div>
        </>
      )}

      <CurlPreview command={curl('POST', `/user/${user}/ingest/${topic}`, curlBody)} />

      {log.length > 0 && (
        <div>
          <h3 style={{ marginBottom: 8 }}>Recent sends</h3>
          <div className="stack" style={{ gap: 6 }}>
            {log.map((l) => (
              <div key={l.at} className="row small">
                <span className={`dot ${l.ok ? 'good' : 'critical'}`} />
                <span className="muted num">{new Date(l.at).toLocaleTimeString()}</span>
                <span>{l.ok ? `Accepted ${l.count}` : 'Failed'}</span>
                <span className="muted">{l.detail}</span>
              </div>
            ))}
          </div>
        </div>
      )}
    </div>
  )
}
