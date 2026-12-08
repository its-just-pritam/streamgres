import { defineConfig } from 'vite'
import react from '@vitejs/plugin-react'

// In development the UI talks to the broker through this proxy, exactly like nginx does in Docker
const broker = process.env.BROKER_URL ?? 'http://localhost:8080'

export default defineConfig({
  plugins: [react()],
  server: {
    port: 3001,
    proxy: {
      '/api': { target: broker, changeOrigin: true, rewrite: (p) => p.replace(/^\/api/, '') },
    },
  },
})
