export function compact(n: number | null | undefined): string {
  if (n === null || n === undefined) return '–'
  if (Math.abs(n) < 10_000) return n.toLocaleString()
  return new Intl.NumberFormat(undefined, { notation: 'compact', maximumFractionDigits: 1 }).format(n)
}

export function bytes(n: number | null | undefined): string {
  if (n === null || n === undefined) return '–'
  const units = ['B', 'KB', 'MB', 'GB', 'TB']
  let i = 0
  let v = n
  while (v >= 1024 && i < units.length - 1) {
    v /= 1024
    i++
  }
  return `${v.toFixed(v < 10 && i > 0 ? 1 : 0)} ${units[i]}`
}

export function ago(iso: string | null | undefined): string {
  if (!iso) return '–'
  const s = Math.round((Date.now() - new Date(iso).getTime()) / 1000)
  if (s < 0) return 'just now'
  if (s < 60) return `${s}s ago`
  if (s < 3600) return `${Math.floor(s / 60)}m ago`
  if (s < 86400) return `${Math.floor(s / 3600)}h ago`
  return `${Math.floor(s / 86400)}d ago`
}

export function dateTime(iso: string | null | undefined): string {
  if (!iso) return '–'
  return new Date(iso).toLocaleString(undefined, {
    year: 'numeric', month: 'short', day: '2-digit', hour: '2-digit', minute: '2-digit', second: '2-digit',
  })
}

/** Pretty-prints JSON values; returns the input unchanged if it is not JSON. */
export function prettyJson(value: string | null | undefined): { text: string; isJson: boolean } {
  if (value === null || value === undefined) return { text: '', isJson: false }
  try {
    const parsed = JSON.parse(value)
    if (typeof parsed === 'object' && parsed !== null) return { text: JSON.stringify(parsed, null, 2), isJson: true }
  } catch {
    /* not JSON */
  }
  return { text: value, isJson: false }
}
