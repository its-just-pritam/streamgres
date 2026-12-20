import { FormEvent, ReactNode, useEffect, useState } from 'react'
import { api } from '../lib/api'
import { useApp } from '../lib/app'
import { ErrorNotice, Modal } from '../components/ui'
import SecretReveal from '../components/SecretReveal'
import { SiteFooter, SiteHeader } from '../components/SiteChrome'
import LandingBackground from '../components/LandingBackground'
import { IconCheck } from '../components/icons'

type Mode = 'login' | 'register'

const COPY: Record<Mode, { title: string; lede: string }> = {
  login: { title: 'Welcome back', lede: 'Sign in with your tenant id to manage your topics, produce messages and watch your consumers.' },
  register: { title: 'Create your tenant', lede: 'A tenant is your own space in Streamgres, with its own topics, storage and client secret. You will see the secret once, right after you create it.' },
}

/**
 * Smoothly opens and closes its content (height and opacity), for the parts of the form only registration needs.
 * `gap` is the spacing its parent puts before it, so a closed one takes no room at all.
 */
function Reveal({ open, gap, children }: { open: boolean; gap: number; children: ReactNode }) {
  return (
    <div className={`ld-reveal${open ? ' open' : ''}`} style={{ marginTop: -gap }} aria-hidden={!open}>
      <div><div style={{ paddingTop: gap }}>{children}</div></div>
    </div>
  )
}

/** Sign-in and registration, shown instead of the console while signed out. Styled like the landing page. */
export default function LoginPage() {
  const { refreshSession } = useApp()
  const [mode, setMode] = useState<Mode>('login')
  const [tenantId, setTenantId] = useState('')
  const [password, setPassword] = useState('')
  const [confirm, setConfirm] = useState('')
  const [busy, setBusy] = useState(false)
  const [error, setError] = useState<unknown>(null)
  const [registered, setRegistered] = useState<{ tenantId: string; clientSecret: string } | null>(null)

  useEffect(() => {
    document.title = 'Sign in · Streamgres'
    return () => { document.title = 'Streamgres Console' }
  }, [])

  const mismatch = mode === 'register' && confirm !== '' && confirm !== password

  async function submit(e: FormEvent) {
    e.preventDefault()
    if (mode === 'register' && password !== confirm) return setError(new Error('Passwords do not match'))
    setBusy(true)
    setError(null)
    try {
      if (mode === 'login') {
        await api.login(tenantId.trim(), password)
        await refreshSession()
      } else {
        // Registering also signs in; the console opens once the secret has been copied
        setRegistered(await api.register(tenantId.trim(), password))
      }
    } catch (err) {
      setError(err)
    } finally {
      setBusy(false)
    }
  }

  const register = mode === 'register'

  return (
    <div className="ld ld-auth ld-has-bg">
      <LandingBackground />
      <SiteHeader />
      <main className="ld-hero ld-auth-main">
        <div className="ld-wrap ld-auth-grid">
          <div className="ld-auth-intro">
            <div className="ld-eyebrow">Streamgres console</div>
            {/* Both texts share one grid cell and cross-fade, so the column keeps its height when the mode changes */}
            <div className="ld-swap">
              {(['login', 'register'] as Mode[]).map((m) => (
                <div key={m} className={m === mode ? 'on' : ''} aria-hidden={m !== mode}>
                  <h1 className="ld-title ld-auth-title">{COPY[m].title}</h1>
                  <p className="ld-lede">{COPY[m].lede}</p>
                </div>
              ))}
            </div>
            <ul className="ld-checks">
              <li><IconCheck size={15} /> Create topics and partitions in seconds</li>
              <li><IconCheck size={15} /> Browse messages without moving any offset</li>
              <li><IconCheck size={15} /> Watch lag and run a live consumer</li>
            </ul>
          </div>

          <div className="card ld-auth-card">
        <div className={`ld-seg ${mode}`} role="group" aria-label="Sign in or create a tenant">
          <span className="ld-seg-thumb" aria-hidden />
          {(['login', 'register'] as Mode[]).map((m) => (
            <button key={m} type="button" className={m === mode ? 'on' : ''} aria-pressed={m === mode}
              onClick={() => { setMode(m); setError(null) }}>
              {m === 'login' ? 'Sign in' : 'Create tenant'}
            </button>
          ))}
        </div>
        <form className="stack" style={{ gap: 14, marginTop: 20 }} onSubmit={submit}>
          <label className="field">
            <span>Tenant id</span>
            <input autoFocus autoComplete="username" value={tenantId} onChange={(e) => setTenantId(e.target.value)} required
              pattern={register ? '[A-Za-z0-9_\\-]{3,64}' : undefined} />
            <Reveal open={register} gap={6}>
              <span className="hint">3 to 64 letters, digits, _ or -. It appears in every API path.</span>
            </Reveal>
          </label>
          <label className="field">
            <span>Password</span>
            <input type="password" autoComplete={register ? 'new-password' : 'current-password'}
              value={password} onChange={(e) => setPassword(e.target.value)} required minLength={register ? 8 : undefined} />
            <Reveal open={register} gap={6}>
              <span className="hint">At least 8 characters.</span>
            </Reveal>
          </label>
          <Reveal open={register} gap={14}>
            <label className="field">
              <span>Confirm password</span>
              {/* Disabled while hidden: skipped by Tab and by form validation */}
              <input type="password" autoComplete="new-password" value={confirm} onChange={(e) => setConfirm(e.target.value)}
                required={register} disabled={!register} />
              {mismatch && <span className="err">Passwords do not match</span>}
            </label>
          </Reveal>
          <ErrorNotice error={error} />
          <button className="btn primary ld-btn-lg" type="submit" disabled={busy || mismatch}>
            {busy ? 'Please wait…' : register ? 'Create tenant' : 'Sign in'}
          </button>
        </form>
          </div>
        </div>
      </main>
      <SiteFooter />

      {registered && (
        <Modal
          title={`Tenant ${registered.tenantId} created`}
          onClose={() => refreshSession()}
          wide
          footer={<button className="btn primary" onClick={() => refreshSession()}>I have saved it, open the console</button>}
        >
          <SecretReveal tenantId={registered.tenantId} secret={registered.clientSecret} />
        </Modal>
      )}
    </div>
  )
}
