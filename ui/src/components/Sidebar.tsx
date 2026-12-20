import { ReactNode, useEffect, useState } from 'react'
import { createPortal } from 'react-dom'
import { NavLink } from 'react-router-dom'
import { useQuery } from '@tanstack/react-query'
import { api } from '../lib/api'
import { useApp } from '../lib/app'
import { useOverview } from '../lib/hooks'
import {
  IconDocs, IconExternal, IconGroups, IconLive, IconLogout, IconMoon, IconOverview, IconPerformance, IconProduce,
  IconRefresh, IconSearch, IconSidebar, IconSun, IconTopics,
} from './icons'
import { CommandPalette, isMac } from './CommandPalette'

interface Item { to: string; label: string; icon: ReactNode; end?: boolean; count?: number; live?: boolean }

const REFRESH: { ms: number | false; label: string }[] = [
  { ms: 2000, label: '2s' },
  { ms: 5000, label: '5s' },
  { ms: 15000, label: '15s' },
  { ms: false, label: 'Off' },
]

function initials(name: string) {
  const parts = name.split(/[\s._-]+/).filter(Boolean)
  return ((parts[0]?.[0] ?? '?') + (parts[1]?.[0] ?? '')).toUpperCase()
}

export function useSidebarCollapsed() {
  const [collapsed, setCollapsed] = useState(() => localStorage.getItem('sg.sidebar') === 'collapsed')
  useEffect(() => localStorage.setItem('sg.sidebar', collapsed ? 'collapsed' : 'expanded'), [collapsed])
  return [collapsed, setCollapsed] as const
}

export default function Sidebar({ collapsed, onToggle }: { collapsed: boolean; onToggle: () => void }) {
  const { user, logout, theme, toggleTheme, refreshMs, setRefreshMs } = useApp()
  const health = useQuery({ queryKey: ['health'], queryFn: api.health, refetchInterval: 5000, retry: false })
  const overview = useOverview().data
  const status = health.isLoading ? 'checking' : health.data?.status === 'UP' ? 'online' : 'offline'
  const statusText = { checking: 'Connecting…', online: 'Broker online', offline: 'Broker unreachable' }[status]

  const sections: { label: string; items: Item[] }[] = [
    {
      label: 'Monitor',
      items: [
        { to: '/', label: 'Overview', icon: <IconOverview />, end: true },
        { to: '/performance', label: 'Performance', icon: <IconPerformance /> },
        { to: '/consumers', label: 'Consumer groups', icon: <IconGroups />, count: overview?.consumerGroups },
        { to: '/live', label: 'Live consumer', icon: <IconLive />, count: overview?.liveSessions, live: !!overview?.liveSessions },
      ],
    },
    {
      label: 'Data',
      items: [
        { to: '/topics', label: 'Topics', icon: <IconTopics />, count: overview?.topics },
        { to: '/produce', label: 'Produce', icon: <IconProduce /> },
      ],
    },
  ]

  const refreshIndex = Math.max(0, REFRESH.findIndex((r) => r.ms === refreshMs))
  const refreshLabel = REFRESH[refreshIndex].label
  const cycleRefresh = () => setRefreshMs(REFRESH[(refreshIndex + 1) % REFRESH.length].ms)

  // Quick finder: the search button, or ⌘K / Ctrl+K anywhere in the console
  const [finder, setFinder] = useState(false)
  useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === 'k') { e.preventDefault(); setFinder((f) => !f) }
    }
    window.addEventListener('keydown', onKey)
    return () => window.removeEventListener('keydown', onKey)
  }, [])
  const shortcut = isMac ? '⌘K' : 'Ctrl K'

  return (
    <aside className={`sidebar ${collapsed ? 'collapsed' : ''}`} aria-label="Main navigation">
      <div className="sb-card">
      <div className="sb-head">
        <span className={`sb-logo-wrap ${status}`} title={collapsed ? statusText : undefined}>
          <img src="/icon-192.png" width={30} height={30} alt="" className="sb-logo" />
          {collapsed && <span className="sb-status-dot" />}
        </span>
        <div className="sb-brand">
          <div className="sb-brand-name">Streamgres</div>
        </div>
        <button className="sb-icon-btn sb-collapse" onClick={onToggle}
          aria-label={collapsed ? 'Expand sidebar' : 'Collapse sidebar'} title={collapsed ? 'Expand sidebar' : 'Collapse sidebar'}>
          <IconSidebar />
        </button>
      </div>

      <button className="sb-search" onClick={() => setFinder(true)} aria-label={`Search or jump to (${shortcut})`}
        title={collapsed ? `Search or jump to (${shortcut})` : undefined}>
        <IconSearch size={15} />
        <span className="sb-search-text">Search or jump to…</span>
        <kbd className="sb-kbd">{shortcut}</kbd>
      </button>

      <nav className="sb-nav">
        {sections.map((s) => (
          <div className="sb-section" key={s.label}>
            <div className="sb-label">{s.label}</div>
            {s.items.map((n) => (
              <NavLink key={n.to} to={n.to} end={n.end} title={collapsed ? n.label : undefined}
                className={({ isActive }) => `sb-link ${isActive ? 'active' : ''}`}>
                <span className="sb-link-icon">{n.icon}{collapsed && n.live && <span className="sb-live-dot" />}</span>
                <span className="sb-link-label">{n.label}</span>
                {n.count !== undefined && n.count > 0 && (
                  <span className={`sb-count ${n.live ? 'live' : ''}`}>{n.live && <span className="sb-live-dot" />}{n.count}</span>
                )}
              </NavLink>
            ))}
          </div>
        ))}
        <div className="sb-section">
          <div className="sb-label">Resources</div>
          <a href="/docs/" target="_blank" rel="noopener" className="sb-link" title={collapsed ? 'Documentation (opens in a new tab)' : 'Opens in a new tab'}>
            <span className="sb-link-icon"><IconDocs /></span>
            <span className="sb-link-label">Documentation</span>
            <span className="sb-trail"><IconExternal size={13} /></span>
          </a>
        </div>
      </nav>

      <div className="sb-foot">
        {collapsed ? (
          <div className="sb-prefs-rail">
            <button className="sb-icon-btn" onClick={cycleRefresh} title={`Auto-refresh: ${refreshLabel} (click to change)`} aria-label={`Auto-refresh ${refreshLabel}`}>
              <IconRefresh />
            </button>
            <button className="sb-icon-btn" onClick={toggleTheme} title="Toggle theme" aria-label="Toggle theme">
              {theme === 'dark' ? <IconSun /> : <IconMoon />}
            </button>
          </div>
        ) : (
          <div className="sb-status-card">
            <div className="sb-status-row">
              <span className={`sb-status ${status}`} role="status"><span className="sb-status-dot" />{statusText}</span>
              <span className="sb-refresh-note">{refreshMs ? `refresh ${refreshLabel}` : 'refresh off'}</span>
            </div>
            <div className="sb-prefs">
              <div className="sb-seg sb-seg-fill" role="radiogroup" aria-label="Auto-refresh interval" title="Auto-refresh">
                {REFRESH.map((r) => (
                  <button key={r.label} role="radio" aria-checked={r.ms === refreshMs}
                    className={r.ms === refreshMs ? 'on' : ''} onClick={() => setRefreshMs(r.ms)}>{r.label}</button>
                ))}
              </div>
              <div className="sb-seg" role="radiogroup" aria-label="Theme">
                <button role="radio" aria-checked={theme === 'light'} className={theme === 'light' ? 'on' : ''}
                  onClick={() => theme !== 'light' && toggleTheme()} title="Light theme" aria-label="Light theme"><IconSun size={14} /></button>
                <button role="radio" aria-checked={theme === 'dark'} className={theme === 'dark' ? 'on' : ''}
                  onClick={() => theme !== 'dark' && toggleTheme()} title="Dark theme" aria-label="Dark theme"><IconMoon size={14} /></button>
              </div>
            </div>
          </div>
        )}

        <div className="sb-user">
          <NavLink to="/account" className={({ isActive }) => `sb-user-link ${isActive ? 'active' : ''}`}
            title={collapsed ? `${user} · Account settings` : 'Account settings'}>
            <span className="sb-avatar" aria-hidden>{initials(user)}</span>
            <span className="sb-user-text">
              <span className="sb-user-name">{user}</span>
              <span className="sb-user-sub">Account settings</span>
            </span>
          </NavLink>
          <button className="sb-icon-btn" onClick={() => logout()} aria-label="Sign out" title="Sign out">
            <IconLogout />
          </button>
        </div>
      </div>
      </div>
      {/* Rendered into the shell, outside the sticky sidebar, so it layers above the whole page */}
      {finder && createPortal(<CommandPalette onClose={() => setFinder(false)} />, document.querySelector('.shell') ?? document.body)}
    </aside>
  )
}
