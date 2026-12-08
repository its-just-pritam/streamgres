import { NavLink, Navigate, Route, Routes } from 'react-router-dom'
import { useQuery } from '@tanstack/react-query'
import { api } from './lib/api'
import { useApp } from './lib/app'
import { IconGroups, IconLive, IconMoon, IconOverview, IconProduce, IconSun, IconTopics } from './components/icons'
import OverviewPage from './pages/Overview'
import TopicsPage from './pages/Topics'
import TopicDetailPage from './pages/TopicDetail'
import ProducePage from './pages/Produce'
import GroupsPage from './pages/Groups'
import LivePage from './pages/Live'

const nav = [
  { to: '/', label: 'Overview', icon: <IconOverview />, end: true },
  { to: '/topics', label: 'Topics', icon: <IconTopics /> },
  { to: '/produce', label: 'Produce', icon: <IconProduce /> },
  { to: '/consumers', label: 'Consumer groups', icon: <IconGroups /> },
  { to: '/live', label: 'Live consumer', icon: <IconLive /> },
]

export default function App() {
  const { user, setUser, theme, toggleTheme, refreshMs, setRefreshMs } = useApp()
  const health = useQuery({ queryKey: ['health'], queryFn: api.health, refetchInterval: 5000, retry: false })
  const tenants = useQuery({ queryKey: ['tenants'], queryFn: api.tenants })
  const up = health.data?.status === 'UP'

  return (
    <div className="shell">
      <aside className="sidebar">
        <div className="brand">
          <img src="/icon-192.png" width={28} height={28} alt="" />
          <div>
            <div className="brand-name">Streamgres</div>
            <div className="brand-sub">Console</div>
          </div>
        </div>
        {nav.map((n) => (
          <NavLink key={n.to} to={n.to} end={n.end} className={({ isActive }) => `nav-link ${isActive ? 'active' : ''}`}>
            {n.icon}
            {n.label}
          </NavLink>
        ))}
        <div className="sidebar-foot">
          <label className="field">
            <span>User</span>
            <select value={user} onChange={(e) => setUser(e.target.value)}>
              {(tenants.data ?? [user]).map((t) => <option key={t}>{t}</option>)}
            </select>
          </label>
          <label className="field">
            <span>Auto-refresh</span>
            <select value={String(refreshMs)} onChange={(e) => setRefreshMs(e.target.value === 'false' ? false : Number(e.target.value))}>
              <option value="2000">Every 2s</option>
              <option value="5000">Every 5s</option>
              <option value="15000">Every 15s</option>
              <option value="false">Off</option>
            </select>
          </label>
          <div className="row">
            <span className={`dot ${up ? 'good' : 'critical'}`} />
            <span className="small">{health.isLoading ? 'Checking broker…' : up ? 'Broker online' : 'Broker unreachable'}</span>
            <div className="spacer" />
            <button className="btn ghost icon sm" onClick={toggleTheme} aria-label="Toggle theme" title="Toggle theme">
              {theme === 'dark' ? <IconSun /> : <IconMoon />}
            </button>
          </div>
        </div>
      </aside>
      <main className="main">
        <Routes>
          <Route path="/" element={<OverviewPage />} />
          <Route path="/topics" element={<TopicsPage />} />
          <Route path="/topics/:name" element={<TopicDetailPage />} />
          <Route path="/produce" element={<ProducePage />} />
          <Route path="/consumers" element={<GroupsPage />} />
          <Route path="/live" element={<LivePage />} />
          <Route path="*" element={<Navigate to="/" replace />} />
        </Routes>
      </main>
    </div>
  )
}
