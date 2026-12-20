import { KeyboardEvent, ReactNode, useEffect, useId, useMemo, useRef, useState } from 'react'
import { useNavigate } from 'react-router-dom'
import { useOverview } from '../lib/hooks'
import { compact } from '../lib/format'
import { IconDocs, IconExternal, IconGroups, IconLive, IconOverview, IconPerformance, IconProduce, IconSearch, IconTopics, IconUser } from './icons'

interface Entry {
  id: string
  group: 'Pages' | 'Topics'
  label: string
  meta?: string
  icon: ReactNode
  keywords?: string
  run: () => void
}

export const isMac = typeof navigator !== 'undefined' && /Mac|iPhone|iPad/.test(navigator.platform)

/** Quick finder: type to jump to any console page or topic. Opened from the sidebar or with ⌘K / Ctrl+K. */
export function CommandPalette({ onClose }: { onClose: () => void }) {
  const navigate = useNavigate()
  const topics = useOverview().data?.topicSummaries ?? []
  const [query, setQuery] = useState('')
  const [active, setActive] = useState(0)
  const input = useRef<HTMLInputElement>(null)
  const list = useRef<HTMLUListElement>(null)
  const id = useId()

  const go = (to: string) => () => { navigate(to); onClose() }
  const entries: Entry[] = useMemo(() => [
    { id: 'overview', group: 'Pages', label: 'Overview', icon: <IconOverview size={16} />, keywords: 'home dashboard', run: go('/') },
    { id: 'performance', group: 'Pages', label: 'Performance', icon: <IconPerformance size={16} />, keywords: 'throughput latency metrics prometheus', run: go('/performance') },
    { id: 'groups', group: 'Pages', label: 'Consumer groups', icon: <IconGroups size={16} />, keywords: 'consumers offsets lag', run: go('/consumers') },
    { id: 'live', group: 'Pages', label: 'Live consumer', icon: <IconLive size={16} />, keywords: 'stream consume watch', run: go('/live') },
    { id: 'topics', group: 'Pages', label: 'Topics', icon: <IconTopics size={16} />, keywords: 'list', run: go('/topics') },
    { id: 'new-topic', group: 'Pages', label: 'Create a topic', icon: <IconTopics size={16} />, keywords: 'new add', run: go('/topics?create=1') },
    { id: 'produce', group: 'Pages', label: 'Produce', icon: <IconProduce size={16} />, keywords: 'send publish message', run: go('/produce') },
    { id: 'account', group: 'Pages', label: 'Account settings', icon: <IconUser size={16} />, keywords: 'tenant secret password profile', run: go('/account') },
    {
      id: 'docs', group: 'Pages', label: 'Documentation', meta: 'Opens in a new tab', icon: <IconDocs size={16} />, keywords: 'help guide api',
      run: () => { window.open('/docs/', '_blank', 'noopener'); onClose() },
    },
    ...topics.map((t): Entry => ({
      id: `topic-${t.name}`, group: 'Topics', label: t.name,
      meta: `${t.partitions} partition${t.partitions === 1 ? '' : 's'} · ${compact(t.messages)} messages`,
      icon: <IconTopics size={16} />, keywords: [t.environment, ...(t.tags ?? [])].filter(Boolean).join(' '),
      run: go(`/topics/${encodeURIComponent(t.name)}`),
    })),
  ], [topics])

  const q = query.trim().toLowerCase()
  // Names match anywhere; hidden keywords only at the start of a word (so "ord" finds orders, not "password")
  const matches = (e: Entry) => e.label.toLowerCase().includes(q) || (e.keywords ?? '').toLowerCase().split(/\s+/).some((w) => w.startsWith(q))
  const results = q ? entries.filter(matches) : entries

  useEffect(() => { input.current?.focus() }, [])
  useEffect(() => { setActive(0) }, [q])
  useEffect(() => {
    list.current?.querySelector(`[data-index="${active}"]`)?.scrollIntoView({ block: 'nearest' })
  }, [active])

  const onKey = (e: KeyboardEvent) => {
    if (e.key === 'ArrowDown') { e.preventDefault(); setActive((a) => Math.min(results.length - 1, a + 1)) }
    else if (e.key === 'ArrowUp') { e.preventDefault(); setActive((a) => Math.max(0, a - 1)) }
    else if (e.key === 'Enter') { e.preventDefault(); results[active]?.run() }
    else if (e.key === 'Escape') { e.preventDefault(); e.stopPropagation(); onClose() }
  }

  let lastGroup = ''
  return (
    <div className="cmdk-overlay" onMouseDown={(e) => e.target === e.currentTarget && onClose()}>
      <div className="cmdk" role="dialog" aria-modal="true" aria-label="Search or jump to">
        <div className="cmdk-input">
          <IconSearch size={16} />
          <input ref={input} value={query} onChange={(e) => setQuery(e.target.value)} onKeyDown={onKey}
            placeholder="Search pages and topics…" role="combobox" aria-expanded="true" aria-controls={`${id}-list`}
            aria-activedescendant={results.length ? `${id}-${active}` : undefined} aria-autocomplete="list" />
          <kbd>esc</kbd>
        </div>
        <ul id={`${id}-list`} ref={list} role="listbox" aria-label="Results" className="cmdk-list">
          {results.map((e, i) => {
            const heading = e.group !== lastGroup ? e.group : null
            lastGroup = e.group
            return [
              heading && <li key={`h-${heading}`} role="presentation" className="cmdk-group">{heading}</li>,
              <li key={e.id} id={`${id}-${i}`} data-index={i} role="option" aria-selected={i === active}
                className={`cmdk-item ${i === active ? 'active' : ''}`} onMouseMove={() => setActive(i)} onClick={() => e.run()}>
                <span className="cmdk-icon">{e.icon}</span>
                <span className="cmdk-label">{e.label}</span>
                {e.meta && <span className="cmdk-meta">{e.meta}</span>}
                {e.id === 'docs' && <IconExternal size={13} />}
              </li>,
            ]
          })}
          {!results.length && <li className="cmdk-empty" role="presentation">No pages or topics match “{query}”.</li>}
        </ul>
        <div className="cmdk-foot"><span><kbd>↑</kbd><kbd>↓</kbd> move</span><span><kbd>↵</kbd> open</span><span><kbd>esc</kbd> close</span></div>
      </div>
    </div>
  )
}
