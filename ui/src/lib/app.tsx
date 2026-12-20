import { createContext, ReactNode, useCallback, useContext, useEffect, useMemo, useState } from 'react'
import { useQuery, useQueryClient } from '@tanstack/react-query'
import { api, ApiError, Me, UNAUTHORIZED_EVENT } from './api'

type Theme = 'light' | 'dark'
type ToastKind = 'good' | 'critical' | 'info'
interface Toast { id: number; kind: ToastKind; title: string; detail?: string }

type Session = { status: 'loading' } | { status: 'anonymous' } | { status: 'signed-in'; me: Me }

interface AppState {
  /** The signed-in tenant id ('' while signed out). Every /user/{tenantId} call uses it. */
  user: string
  session: Session
  /** Re-reads the session after logging in or registering. */
  refreshSession: () => Promise<unknown>
  logout: () => Promise<void>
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
  const queryClient = useQueryClient()
  const me = useQuery({
    queryKey: ['me'],
    queryFn: async () => {
      try {
        return await api.me()
      } catch (e) {
        if (e instanceof ApiError && e.status === 401) return null
        throw e
      }
    },
    retry: false,
    staleTime: Infinity,
  })
  const session: Session = me.isLoading
    ? { status: 'loading' }
    : me.data ? { status: 'signed-in', me: me.data } : { status: 'anonymous' }
  const user = me.data?.tenantId ?? ''
  const [theme, setTheme] = useState<Theme>(() =>
    stored<Theme>('sg.theme', window.matchMedia('(prefers-color-scheme: dark)').matches ? 'dark' : 'light'),
  )
  const [refreshMs, setRefreshState] = useState<number | false>(() => stored<number | false>('sg.refresh', 5000))
  const [toasts, setToasts] = useState<Toast[]>([])

  useEffect(() => {
    document.documentElement.dataset.theme = theme
    localStorage.setItem('sg.theme', JSON.stringify(theme))
  }, [theme])

  // Any 401 from the broker means the session is gone: drop cached data and show the login page
  useEffect(() => {
    const onUnauthorized = () => {
      if (queryClient.getQueryData(['me'])) {
        queryClient.removeQueries({ predicate: (q) => q.queryKey[0] !== 'me' })
        queryClient.setQueryData(['me'], null)
      }
    }
    window.addEventListener(UNAUTHORIZED_EVENT, onUnauthorized)
    return () => window.removeEventListener(UNAUTHORIZED_EVENT, onUnauthorized)
  }, [queryClient])

  const refreshSession = useCallback(() => queryClient.invalidateQueries({ queryKey: ['me'] }), [queryClient])
  const logout = useCallback(async () => {
    try {
      await api.logout()
    } finally {
      // Keep the ['me'] query itself: App observes it, and clear() would orphan that observer so the
      // sign-out would only show after a reload. Drop everything else, then mark the session gone.
      queryClient.cancelQueries()
      queryClient.removeQueries({ predicate: (q) => q.queryKey[0] !== 'me' })
      queryClient.setQueryData(['me'], null)
    }
  }, [queryClient])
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
    () => ({
      user, session, refreshSession, logout,
      theme, toggleTheme: () => setTheme((t) => (t === 'dark' ? 'light' : 'dark')), refreshMs, setRefreshMs, toast,
    }),
    [user, me.data, me.isLoading, refreshSession, logout, theme, refreshMs, setRefreshMs, toast],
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
