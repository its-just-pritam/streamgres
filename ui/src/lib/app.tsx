import { createContext, ReactNode, useCallback, useContext, useEffect, useMemo, useState } from 'react'

type Theme = 'light' | 'dark'
type ToastKind = 'good' | 'critical' | 'info'
interface Toast { id: number; kind: ToastKind; title: string; detail?: string }

interface AppState {
  user: string
  setUser: (u: string) => void
  theme: Theme
  toggleTheme: () => void
  refreshMs: number | false
  setRefreshMs: (ms: number | false) => void
  toast: (kind: ToastKind, title: string, detail?: string) => void
}

const Ctx = createContext<AppState | null>(null)

function stored<T>(key: string, fallback: T): T {
  try {
    const raw = localStorage.getItem(key)
    return raw === null ? fallback : (JSON.parse(raw) as T)
  } catch {
    return fallback
  }
}

export function AppProvider({ children }: { children: ReactNode }) {
  const [user, setUserState] = useState<string>(() => stored('sg.user', 'ADMIN'))
  const [theme, setTheme] = useState<Theme>(() =>
    stored<Theme>('sg.theme', window.matchMedia('(prefers-color-scheme: dark)').matches ? 'dark' : 'light'),
  )
  const [refreshMs, setRefreshState] = useState<number | false>(() => stored<number | false>('sg.refresh', 5000))
  const [toasts, setToasts] = useState<Toast[]>([])

  useEffect(() => {
    document.documentElement.dataset.theme = theme
    localStorage.setItem('sg.theme', JSON.stringify(theme))
  }, [theme])

  const setUser = useCallback((u: string) => {
    setUserState(u)
    localStorage.setItem('sg.user', JSON.stringify(u))
  }, [])
  const setRefreshMs = useCallback((ms: number | false) => {
    setRefreshState(ms)
    localStorage.setItem('sg.refresh', JSON.stringify(ms))
  }, [])
  const toast = useCallback((kind: ToastKind, title: string, detail?: string) => {
    const id = Date.now() + Math.random()
    setToasts((t) => [...t, { id, kind, title, detail }])
    setTimeout(() => setToasts((t) => t.filter((x) => x.id !== id)), kind === 'critical' ? 7000 : 3500)
  }, [])

  const value = useMemo(
    () => ({ user, setUser, theme, toggleTheme: () => setTheme((t) => (t === 'dark' ? 'light' : 'dark')), refreshMs, setRefreshMs, toast }),
    [user, setUser, theme, refreshMs, setRefreshMs, toast],
  )

  return (
    <Ctx.Provider value={value}>
      {children}
      <div className="toasts" role="status" aria-live="polite">
        {toasts.map((t) => (
          <div key={t.id} className="toast">
            <span className={`dot ${t.kind === 'info' ? 'neutral' : t.kind}`} style={{ marginTop: 5 }} />
            <div>
              <div style={{ fontWeight: 500 }}>{t.title}</div>
              {t.detail && <div className="small muted" style={{ marginTop: 2, wordBreak: 'break-word' }}>{t.detail}</div>}
            </div>
          </div>
        ))}
      </div>
    </Ctx.Provider>
  )
}

export function useApp(): AppState {
  const ctx = useContext(Ctx)
  if (!ctx) throw new Error('useApp outside AppProvider')
  return ctx
}
