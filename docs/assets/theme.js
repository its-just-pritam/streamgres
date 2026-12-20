/*
 * Theme for the documentation. Shares the 'sg.theme' setting with the landing page and console (same origin),
 * so the whole site stays light or dark together. Loaded in <head>, so the theme is set before the first paint.
 */
(function () {
  var KEY = 'sg.theme'
  var root = document.documentElement
  var SUN = '<svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><circle cx="12" cy="12" r="4"/><path d="M12 2v2M12 20v2M4.9 4.9l1.4 1.4M17.7 17.7l1.4 1.4M2 12h2M20 12h2M4.9 19.1l1.4-1.4M17.7 6.3l1.4-1.4"/></svg>'
  var MOON = '<svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M21 12.8A9 9 0 1 1 11.2 3a7 7 0 0 0 9.8 9.8z"/></svg>'

  function saved() {
    try {
      var t = JSON.parse(localStorage.getItem(KEY))
      if (t === 'light' || t === 'dark') return t
    } catch (e) {}
    return null
  }
  function osTheme() {
    return window.matchMedia && matchMedia('(prefers-color-scheme: dark)').matches ? 'dark' : 'light'
  }

  root.dataset.theme = saved() || osTheme()

  function syncButton() {
    var btn = document.querySelector('.topbar-theme')
    if (!btn) return
    var dark = root.dataset.theme === 'dark'
    btn.innerHTML = dark ? SUN : MOON
    btn.setAttribute('aria-label', dark ? 'Switch to light theme' : 'Switch to dark theme')
    btn.title = btn.getAttribute('aria-label')
  }

  document.addEventListener('DOMContentLoaded', function () {
    var btn = document.querySelector('.topbar-theme')
    if (btn) {
      btn.addEventListener('click', function () {
        root.dataset.theme = root.dataset.theme === 'dark' ? 'light' : 'dark'
        try { localStorage.setItem(KEY, JSON.stringify(root.dataset.theme)) } catch (e) {}
        syncButton()
      })
    }
    syncButton()
  })

  // Follow a change made in another tab (the console or the landing page)
  window.addEventListener('storage', function (e) {
    if (e.key !== KEY) return
    root.dataset.theme = saved() || osTheme()
    syncButton()
  })
})()
