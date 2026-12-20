import { defineConfig } from 'vite'
import react from '@vitejs/plugin-react'
import { cpSync, existsSync, readFileSync, statSync } from 'node:fs'
import { extname, join, normalize, resolve } from 'node:path'
import type { Plugin } from 'vite'

// In development the UI talks to the broker through this proxy, exactly like nginx does in Docker
const broker = process.env.BROKER_URL ?? 'http://localhost:8080'

// The documentation lives in ../docs (static HTML). It is served at /docs/ by the dev server
// and copied into dist/docs by the build, so the console can link to it in every setup.
const docsDir = resolve(__dirname, '../docs')
const mime: Record<string, string> = {
  '.html': 'text/html; charset=utf-8', '.css': 'text/css', '.js': 'text/javascript',
  '.png': 'image/png', '.svg': 'image/svg+xml', '.jpg': 'image/jpeg', '.ico': 'image/x-icon',
}

function docs(): Plugin {
  let outDir = 'dist'
  return {
    name: 'streamgres-docs',
    configResolved(c) { outDir = resolve(c.root, c.build.outDir) },
    configureServer(server) {
      server.middlewares.use('/docs', (req, res, next) => {
        const url = (req.url ?? '/').split('?')[0]
        if (url === '' || (url === '/' && req.originalUrl === '/docs')) {
          res.statusCode = 301; res.setHeader('Location', '/docs/'); return res.end()
        }
        let file = normalize(join(docsDir, decodeURIComponent(url)))
        if (!file.startsWith(docsDir)) return next()
        if (existsSync(file) && statSync(file).isDirectory()) file = join(file, 'index.html')
        if (!existsSync(file)) return next()
        res.setHeader('Content-Type', mime[extname(file)] ?? 'application/octet-stream')
        res.end(readFileSync(file))
      })
    },
    closeBundle() {
      if (existsSync(docsDir)) cpSync(docsDir, join(outDir, 'docs'), { recursive: true })
      else this.warn(`docs not found at ${docsDir}; /docs/ will be missing from the build`)
    },
  }
}

export default defineConfig({
  plugins: [react(), docs()],
  server: {
    port: 3001,
    proxy: {
      '/api': { target: broker, changeOrigin: true, rewrite: (p) => p.replace(/^\/api/, '') },
    },
  },
})
