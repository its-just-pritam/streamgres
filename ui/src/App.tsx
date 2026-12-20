import { Navigate, Route, Routes } from 'react-router-dom'
import { useApp } from './lib/app'
import Sidebar, { useSidebarCollapsed } from './components/Sidebar'
import PerformancePage from './pages/Performance'
import OverviewPage from './pages/Overview'
import TopicsPage from './pages/Topics'
import TopicDetailPage from './pages/TopicDetail'
import ProducePage from './pages/Produce'
import GroupsPage from './pages/Groups'
import LivePage from './pages/Live'
import LoginPage from './pages/Login'
import AccountPage from './pages/Account'
import { Skeleton } from './components/ui'

export default function App() {
  const { session } = useApp()
  const [collapsed, setCollapsed] = useSidebarCollapsed()

  if (session.status === 'loading') return <div className="auth-shell"><div style={{ width: 320 }}><Skeleton rows={3} /></div></div>
  if (session.status === 'anonymous') return <LoginPage />

  return (
    <div className={`shell ${collapsed ? 'collapsed' : ''}`}>
      <Sidebar collapsed={collapsed} onToggle={() => setCollapsed((c) => !c)} />
      <main className="main">
        <Routes>
          <Route path="/" element={<OverviewPage />} />
          <Route path="/performance" element={<PerformancePage />} />
          <Route path="/topics" element={<TopicsPage />} />
          <Route path="/topics/:name" element={<TopicDetailPage />} />
          <Route path="/produce" element={<ProducePage />} />
          <Route path="/consumers" element={<GroupsPage />} />
          <Route path="/live" element={<LivePage />} />
          <Route path="/account" element={<AccountPage />} />
          <Route path="*" element={<Navigate to="/" replace />} />
        </Routes>
      </main>
    </div>
  )
}
