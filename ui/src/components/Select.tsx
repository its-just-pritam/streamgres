import { CSSProperties, KeyboardEvent, ReactNode, useEffect, useId, useLayoutEffect, useRef, useState } from 'react'
import { IconCheck } from './icons'

export interface SelectOption<T extends string | number> {
  value: T
  label: ReactNode
  /** Second line in the menu, and a faint suffix on the closed control */
  meta?: ReactNode
  /** Right-aligned extra, e.g. a status badge */
  aside?: ReactNode
}

/**
 * Dropdown with rich options (label, detail line, badge). Behaves like a listbox:
 * arrows move, Enter/Space picks, Escape closes, Home/End jump, typing a letter jumps to a match.
 */
export function Select<T extends string | number>({ value, onChange, options, disabled, labelledBy, ariaLabel, placeholder = 'Select…', empty, footer, width, size }: {
  value: T | undefined
  onChange: (v: T) => void
  options: SelectOption<T>[]
  disabled?: boolean
  /** id of the visible label */
  labelledBy?: string
  placeholder?: ReactNode
  /** Shown in the menu when there are no options */
  empty?: ReactNode
  /** Shown under the options, e.g. a "Create…" link */
  footer?: ReactNode
  /** Accessible name when there is no visible label */
  ariaLabel?: string
  /** Fixed control width (default: fill the container) */
  width?: number
  size?: 'sm'
}) {
  const id = useId()
  const [open, setOpen] = useState(false)
  const [active, setActive] = useState(0)
  const root = useRef<HTMLDivElement>(null)
  const trigger = useRef<HTMLButtonElement>(null)
  const list = useRef<HTMLUListElement>(null)
  const [pos, setPos] = useState<CSSProperties>({})
  const selectedIndex = options.findIndex((o) => o.value === value)
  const selected = options[selectedIndex]

  useEffect(() => {
    if (!open) return
    const close = (e: MouseEvent) => { if (!root.current?.contains(e.target as Node)) setOpen(false) }
    document.addEventListener('mousedown', close)
    return () => document.removeEventListener('mousedown', close)
  }, [open])

  useEffect(() => {
    if (open) list.current?.focus()
  }, [open])

  // The menu is fixed to the viewport so scrolling containers (dialogs, tables) never clip it.
  // It opens downwards, or upwards when there is more room above.
  useLayoutEffect(() => {
    if (!open || !trigger.current) return
    const place = () => {
      const r = trigger.current!.getBoundingClientRect()
      const below = window.innerHeight - r.bottom
      const up = below < 240 && r.top > below
      setPos({
        position: 'fixed', left: Math.min(r.left, window.innerWidth - 16 - Math.max(r.width, 200)), minWidth: r.width,
        maxHeight: Math.max(160, (up ? r.top : below) - 16),
        ...(up ? { bottom: window.innerHeight - r.top + 6 } : { top: r.bottom + 6 }),
      })
    }
    place()
    const onScroll = (e: Event) => { if (!root.current?.contains(e.target as Node)) setOpen(false) }
    window.addEventListener('resize', place)
    window.addEventListener('scroll', onScroll, true)
    return () => { window.removeEventListener('resize', place); window.removeEventListener('scroll', onScroll, true) }
  }, [open])

  useEffect(() => {
    list.current?.querySelector(`[data-index="${active}"]`)?.scrollIntoView({ block: 'nearest' })
  }, [active, open])

  const show = () => {
    if (disabled) return
    setActive(Math.max(0, selectedIndex))
    setOpen(true)
  }
  const pick = (i: number) => {
    const o = options[i]
    if (!o) return
    onChange(o.value)
    setOpen(false)
    trigger.current?.focus()
  }

  const onTriggerKey = (e: KeyboardEvent) => {
    if (['ArrowDown', 'ArrowUp', 'Enter', ' '].includes(e.key)) { e.preventDefault(); show() }
  }
  const onListKey = (e: KeyboardEvent) => {
    const last = options.length - 1
    if (e.key === 'ArrowDown') { e.preventDefault(); setActive((a) => Math.min(last, a + 1)) }
    else if (e.key === 'ArrowUp') { e.preventDefault(); setActive((a) => Math.max(0, a - 1)) }
    else if (e.key === 'Home') { e.preventDefault(); setActive(0) }
    else if (e.key === 'End') { e.preventDefault(); setActive(last) }
    else if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); pick(active) }
    else if (e.key === 'Escape') {
      // Close only the menu, not a dialog the dropdown sits in
      e.preventDefault(); e.stopPropagation(); setOpen(false); trigger.current?.focus()
    }
    else if (e.key === 'Tab') setOpen(false)
    else if (e.key.length === 1) {
      const k = e.key.toLowerCase()
      const text = (o: SelectOption<T>) => String(typeof o.label === 'string' ? o.label : o.value).toLowerCase()
      const order = [...options.keys()].map((i) => (active + 1 + i) % options.length)
      const hit = order.find((i) => text(options[i]).startsWith(k))
      if (hit !== undefined) setActive(hit)
    }
  }

  return (
    <div className={`select ${open ? 'open' : ''} ${size ?? ''}`} ref={root} style={width ? { width } : undefined}>
      <button type="button" ref={trigger} className="select-trigger" disabled={disabled}
        aria-haspopup="listbox" aria-expanded={open} aria-controls={`${id}-list`} aria-labelledby={labelledBy ? `${labelledBy} ${id}-value` : undefined} aria-label={labelledBy ? undefined : ariaLabel}
        onClick={() => (open ? setOpen(false) : show())} onKeyDown={onTriggerKey}>
        <span id={`${id}-value`} className="select-value">
          {selected ? <>{selected.label}{selected.meta && <span className="select-meta"> · {selected.meta}</span>}</> : <span className="faint">{placeholder}</span>}
        </span>
        <span className="select-chevron" aria-hidden />
      </button>
      {open && (
        <div className="select-menu" style={pos}>
          <ul id={`${id}-list`} ref={list} role="listbox" tabIndex={-1} aria-labelledby={labelledBy} aria-label={labelledBy ? undefined : ariaLabel}
            aria-activedescendant={options.length ? `${id}-opt-${active}` : undefined} onKeyDown={onListKey}>
            {options.map((o, i) => (
              <li key={String(o.value)} id={`${id}-opt-${i}`} data-index={i} role="option" aria-selected={o.value === value}
                className={`select-option ${i === active ? 'active' : ''} ${o.value === value ? 'selected' : ''}`}
                onMouseEnter={() => setActive(i)} onMouseDown={(e) => e.preventDefault()} onClick={() => pick(i)}>
                <span className="select-check" aria-hidden>{o.value === value && <IconCheck size={14} />}</span>
                <span className="select-text">
                  <span className="select-label">{o.label}</span>
                  {o.meta && <span className="select-sub">{o.meta}</span>}
                </span>
                {o.aside && <span className="select-aside">{o.aside}</span>}
              </li>
            ))}
          </ul>
          {!options.length && empty && <div className="select-empty">{empty}</div>}
          {footer && <div className="select-footer">{footer}</div>}
        </div>
      )}
    </div>
  )
}
