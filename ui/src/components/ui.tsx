import { ReactNode, useEffect, useState } from 'react'
import { IconAlert, IconCheck, IconCopy, IconInfo, IconTerminal, IconX } from './icons'

/** Small (i) button that reveals a description on hover or keyboard focus. */
export function InfoTip({ children }: { children: ReactNode }) {
  return (
    <span className="infotip">
      <button type="button" className="infotip-btn" aria-label="More info"><IconInfo size={13} /></button>
      <span role="tooltip" className="infotip-body">{children}</span>
    </span>
  )
}

export function Card({ title, subtitle, info, actions, children, pad = true }: {
  title?: ReactNode; subtitle?: ReactNode; info?: ReactNode; actions?: ReactNode; children: ReactNode; pad?: boolean
}) {
  return (
    <section className="card">
      {(title || actions) && (
        <div className="card-head">
          <div>
            {title && <h2 className="title-row">{title}{info && <InfoTip>{info}</InfoTip>}</h2>}
            {subtitle && <p>{subtitle}</p>}
          </div>
          <div className="spacer" />
          {actions}
        </div>
      )}
      {pad ? <div className="card-body">{children}</div> : children}
    </section>
  )
}

export function StatTile({ label, value, note, info, badge, visual }: {
  label: string; value: ReactNode; note?: ReactNode; info?: ReactNode
  /** Shown beside the value, e.g. a status badge */
  badge?: ReactNode
  /** Small graphic under the value showing what the number is made of */
  visual?: ReactNode
}) {
  return (
    <div className="card tile">
      <div className="tile-label title-row">{label}{info && <InfoTip>{info}</InfoTip>}</div>
      <div className="tile-value-row">
        <div className="tile-value">{value}</div>
        {badge}
      </div>
      {visual && <div className="tile-visual">{visual}</div>}
      {note && <div className="tile-note">{note}</div>}
    </div>
  )
}

/** Proportional segments (e.g. messages per partition) with a short label row underneath. */
export function Segments({ items, max = 4, format, caption }: {
  items: { label: string; value: number }[]; max?: number; format?: (n: number) => string
  /** Replaces the per-segment labels when they would not fit */
  caption?: ReactNode
}) {
  const nonZero = items.filter((i) => i.value > 0)
  if (!nonZero.length) return <div className="seg-bar"><span style={{ flex: 1, opacity: 0.25 }} /></div>
  const sorted = [...nonZero].sort((a, b) => b.value - a.value)
  const labelled = new Set(sorted.slice(0, max).map((i) => i.label))
  const top = Math.max(...nonZero.map((i) => i.value))
  const rest = nonZero.filter((i) => !labelled.has(i.label)).reduce((a, i) => a + i.value, 0)
  const fmt = format ?? ((n: number) => (n < 10_000 ? n.toLocaleString() : new Intl.NumberFormat(undefined, { notation: 'compact', maximumFractionDigits: 1 }).format(n)))
  return (
    <>
      <div className="seg-bar" aria-hidden>
        {nonZero.map((i) => (
          <span key={i.label} title={`${i.label}: ${i.value.toLocaleString()}`} style={{ flex: i.value, opacity: 0.45 + 0.55 * (i.value / top) }} />
        ))}
      </div>
      <div className="seg-labels">
        {caption ? <span>{caption}</span> : <>
        {nonZero.filter((i) => labelled.has(i.label)).map((i) => <span key={i.label}>{i.label} · {fmt(i.value)}</span>)}
        {rest > 0 && <span>Other · {fmt(rest)}</span>}
        </>}
      </div>
    </>
  )
}

/** Thin progress bar with a caption, e.g. "11 of 11 acknowledged". */
export function Progress({ value, caption, tone = 'accent' }: { value: number; caption: ReactNode; tone?: 'accent' | 'good' | 'warning' }) {
  const pct = Math.max(0, Math.min(1, value)) * 100
  return (
    <>
      <div className="progress" role="progressbar" aria-valuemin={0} aria-valuemax={100} aria-valuenow={Math.round(pct)}>
        <span className={tone} style={{ width: `${pct}%` }} />
      </div>
      <div className="seg-labels"><span>{caption}</span></div>
    </>
  )
}

/** Group/consumer state, always shown as dot + label (never colour alone). */
export function StateBadge({ state }: { state: string }) {
  const map: Record<string, { cls: string; label: string }> = {
    ACTIVE: { cls: 'good', label: 'Active' },
    CONSUMING: { cls: 'good', label: 'Consuming' },
    EMPTY: { cls: '', label: 'Empty' },
    IDLE: { cls: '', label: 'Idle' },
    LEFT: { cls: '', label: 'Stopped' },
    JOINING: { cls: 'info', label: 'Joining' },
    REBALANCING: { cls: 'warning', label: 'Rebalancing' },
    ERROR: { cls: 'critical', label: 'Error' },
    LIVE: { cls: 'good', label: 'Live' },
    EXPIRED: { cls: 'critical', label: 'Expired' },
  }
  const s = map[state] ?? { cls: '', label: state }
  const dot = s.cls === 'good' ? 'good' : s.cls === 'critical' ? 'critical' : s.cls === 'warning' ? 'warning' : 'neutral'
  return (
    <span className={`badge ${s.cls}`}>
      <span className={`dot ${dot} ${state === 'REBALANCING' || state === 'JOINING' ? 'pulse' : ''}`} style={{ boxShadow: 'none', width: 7, height: 7 }} />
      {s.label}
    </span>
  )
}

export function LagBadge({ lag }: { lag: number }) {
  if (lag === 0) return <span className="badge good"><IconCheck size={12} /> Caught up</span>
  return <span className={`badge ${lag > 1000 ? 'critical' : 'warning'} num`}>{lag.toLocaleString()} behind</span>
}

export function Empty({ title, children, action }: { title: string; children?: ReactNode; action?: ReactNode }) {
  return (
    <div className="empty">
      <h3>{title}</h3>
      {children && <p>{children}</p>}
      {action}
    </div>
  )
}

export function ErrorNotice({ error }: { error: unknown }) {
  if (!error) return null
  return (
    <div className="notice critical">
      <IconAlert />
      <span>{error instanceof Error ? error.message : String(error)}</span>
    </div>
  )
}

export function Skeleton({ rows = 3 }: { rows?: number }) {
  return (
    <div className="stack" style={{ gap: 10, padding: 16 }}>
      {Array.from({ length: rows }, (_, i) => <div key={i} className="skeleton" style={{ width: `${90 - i * 12}%` }} />)}
    </div>
  )
}

export function Modal({ title, onClose, children, footer, wide }: {
  title: ReactNode; onClose: () => void; children: ReactNode; footer?: ReactNode; wide?: boolean
}) {
  useEffect(() => {
    const onKey = (e: KeyboardEvent) => e.key === 'Escape' && onClose()
    window.addEventListener('keydown', onKey)
    return () => window.removeEventListener('keydown', onKey)
  }, [onClose])
  return (
    <div className="overlay" onMouseDown={(e) => e.target === e.currentTarget && onClose()}>
      <div className={`modal ${wide ? 'wide' : ''}`} role="dialog" aria-modal="true">
        <div className="modal-head">
          <h2 style={{ fontSize: 17 }}>{title}</h2>
          <div className="spacer" />
          <button className="btn ghost icon sm" onClick={onClose} aria-label="Close"><IconX /></button>
        </div>
        <div className="modal-body">{children}</div>
        {footer && <div className="modal-foot">{footer}</div>}
      </div>
    </div>
  )
}

/** Destructive confirmation: the user must type the resource name. */
export function ConfirmDelete({ name, what, onCancel, onConfirm, busy, children }: {
  name: string; what: string; onCancel: () => void; onConfirm: () => void; busy?: boolean; children?: ReactNode
}) {
  const [typed, setTyped] = useState('')
  return (
    <Modal
      title={`Delete ${what}`}
      onClose={onCancel}
      footer={
        <>
          <button className="btn" onClick={onCancel}>Cancel</button>
          <button className="btn danger solid" disabled={typed !== name || busy} onClick={onConfirm}>
            {busy ? 'Deleting…' : `Delete ${what}`}
          </button>
        </>
      }
    >
      {children}
      <label className="field">
        <span>Type <code>{name}</code> to confirm</span>
        <input autoFocus value={typed} onChange={(e) => setTyped(e.target.value)} />
      </label>
    </Modal>
  )
}

export function CopyButton({ text, label }: { text: string; label?: string }) {
  const [done, setDone] = useState(false)
  return (
    <button
      className="btn sm ghost copy"
      onClick={() => {
        navigator.clipboard?.writeText(text)
        setDone(true)
        setTimeout(() => setDone(false), 1200)
      }}
      aria-label="Copy"
    >
      {done ? <IconCheck size={14} /> : <IconCopy size={14} />} {label}
    </button>
  )
}

export function Code({ children }: { children: string }) {
  return (
    <pre className="code">
      <CopyButton text={children} />
      {children}
    </pre>
  )
}

/** Toggleable "copy as curl" panel shown under forms. */
export function CurlPreview({ command }: { command: string }) {
  const [open, setOpen] = useState(false)
  return (
    <div>
      <button className="btn sm ghost" onClick={() => setOpen((o) => !o)}>
        <IconTerminal size={14} /> {open ? 'Hide' : 'Show'} curl
      </button>
      {open && <div style={{ marginTop: 8 }}><Code>{command}</Code></div>}
    </div>
  )
}

export function Tabs<T extends string>({ tabs, value, onChange }: {
  tabs: { id: T; label: ReactNode; count?: number }[]; value: T; onChange: (t: T) => void
}) {
  return (
    <div className="tabs" role="tablist">
      {tabs.map((t) => (
        <button key={t.id} role="tab" aria-selected={value === t.id} className={`tab ${value === t.id ? 'on' : ''}`} onClick={() => onChange(t.id)}>
          {t.label}
          {t.count !== undefined && <span className="count">{t.count}</span>}
        </button>
      ))}
    </div>
  )
}

export function Segmented<T extends string>({ options, value, onChange }: {
  options: { id: T; label: ReactNode }[]; value: T; onChange: (v: T) => void
}) {
  return (
    <div className="seg">
      {options.map((o) => (
        <button key={o.id} className={value === o.id ? 'on' : ''} onClick={() => onChange(o.id)} type="button">{o.label}</button>
      ))}
    </div>
  )
}
