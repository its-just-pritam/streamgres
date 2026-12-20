import { ReactNode } from 'react'
import { useApp } from '../lib/app'
import { IconMoon, IconSun } from './icons'

export const CONSOLE_PATH = '/console'

/**
 * Top bar shared by the public pages (landing page and console sign-in), so they look like one site.
 * Section links point at the landing page; on the landing page itself they stay in-page anchors.
 */
export function SiteHeader({ onLanding = false, action }: { onLanding?: boolean; action?: ReactNode }) {
  const { theme, toggleTheme } = useApp()
  const home = onLanding ? '' : '/'
  return (
    <header className="ld-nav">
      <div className="ld-wrap ld-nav-inner">
        <a href="/" className="ld-brand">
          <img src="/icon-192.png" width={28} height={28} alt="" />
          Streamgres
        </a>
        <nav className="ld-links" aria-label="Sections">
          <a href={`${home}#features`}>Features</a>
          <a href="/docs/">Docs</a>
        </nav>
        <div className="ld-nav-actions">
          <button className="btn ghost icon" onClick={toggleTheme}
            aria-label={theme === 'dark' ? 'Switch to light theme' : 'Switch to dark theme'}>
            {theme === 'dark' ? <IconSun size={16} /> : <IconMoon size={16} />}
          </button>
          {action}
        </div>
      </div>
    </header>
  )
}

export function SiteFooter() {
  return (
    <footer className="ld-footer">
      <div className="ld-wrap ld-footer-inner">
        <span>Streamgres</span>
        <nav aria-label="Footer">
          <a href={CONSOLE_PATH}>Console</a>
          <a href="/docs/">Documentation</a>
          <a href="https://github.com/its-just-pritam/streamgres" target="_blank" rel="noopener">GitHub</a>
        </nav>
      </div>
    </footer>
  )
}
