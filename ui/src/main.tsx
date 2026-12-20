import React from 'react'
import ReactDOM from 'react-dom/client'
import { BrowserRouter } from 'react-router-dom'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { AppProvider } from './lib/app'
import App from './App'
import LandingPage from './pages/Landing'
import { CONSOLE_PATH } from './components/SiteChrome'
import './styles.css'

const queryClient = new QueryClient({
  defaultOptions: { queries: { retry: 1, refetchOnWindowFocus: false, staleTime: 1000 } },
})

// The console used to live at the site root; keep old bookmarks such as /topics/orders working
const LEGACY_CONSOLE = /^\/(topics|produce|consumers|live|account)(\/|$)/
if (LEGACY_CONSOLE.test(window.location.pathname)) {
  const { pathname, search, hash } = window.location
  window.history.replaceState(null, '', CONSOLE_PATH + pathname + search + hash)
}

const path = window.location.pathname
const isConsole = path === CONSOLE_PATH || path.startsWith(CONSOLE_PATH + '/')

ReactDOM.createRoot(document.getElementById('root')!).render(
  <React.StrictMode>
    <QueryClientProvider client={queryClient}>
      <AppProvider>
        {isConsole ? (
          // Console routes stay relative ("/topics"); the basename puts them under /console
          <BrowserRouter basename={CONSOLE_PATH}>
            <App />
          </BrowserRouter>
        ) : (
          <LandingPage />
        )}
      </AppProvider>
    </QueryClientProvider>
  </React.StrictMode>,
)
