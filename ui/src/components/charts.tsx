import { ReactNode, useLayoutEffect, useRef, useState } from 'react'
import { compact } from '../lib/format'

function useWidth<T extends HTMLElement>() {
  const ref = useRef<T>(null)
  const [w, setW] = useState(600)
  useLayoutEffect(() => {
    if (!ref.current) return
    const ro = new ResizeObserver(([e]) => setW(e.contentRect.width))
    ro.observe(ref.current)
    return () => ro.disconnect()
  }, [])
  return [ref, w] as const
}

function niceMax(v: number): number {
  if (v <= 0) return 4
  const pow = Math.pow(10, Math.floor(Math.log10(v)))
  const n = v / pow
  const step = n <= 1 ? 1 : n <= 2 ? 2 : n <= 5 ? 5 : 10
  return step * pow
}

/** Single-series column chart: thin columns, 4px rounded tops, hairline grid, hover tooltip. */
export function ColumnChart({ data, height = 200, tooltip, highlight }: {
  data: { label: string; value: number }[]
  height?: number
  tooltip: (d: { label: string; value: number }) => ReactNode
  highlight?: (label: string) => boolean
}) {
  const [ref, width] = useWidth<HTMLDivElement>()
  const [hover, setHover] = useState<number | null>(null)
  const padL = 44, padB = 24, padT = 8
  const innerW = Math.max(10, width - padL)
  const innerH = height - padB - padT
  const max = niceMax(Math.max(...data.map((d) => d.value), 0))
  const ticks = [0, 0.25, 0.5, 0.75, 1].map((f) => f * max)
  const band = innerW / Math.max(1, data.length)
  const barW = Math.min(56, Math.max(2, band * 0.6))
  const showEvery = Math.ceil(data.length / Math.max(1, Math.floor(innerW / 36)))
  const y = (v: number) => padT + innerH - (v / max) * innerH

  return (
    <div className="chart" ref={ref}>
      <svg width={width} height={height} role="img" aria-label="Column chart">
        {ticks.map((t) => (
          <g key={t}>
            <line className={t === 0 ? 'baseline' : 'grid-line'} x1={padL} x2={width} y1={y(t)} y2={y(t)} />
            <text className="tick" x={padL - 8} y={y(t) + 4} textAnchor="end">{compact(t)}</text>
          </g>
        ))}
        {data.map((d, i) => {
          const cx = padL + band * i + band / 2
          const h = Math.max(0, (d.value / max) * innerH)
          const x = cx - barW / 2
          const top = padT + innerH - h
          const r = Math.min(4, barW / 2, h)
          const path = h <= 0 ? '' :
            `M${x},${padT + innerH} V${top + r} Q${x},${top} ${x + r},${top} H${x + barW - r} Q${x + barW},${top} ${x + barW},${top + r} V${padT + innerH} Z`
          const dim = highlight ? !highlight(d.label) : hover !== null && hover !== i
          return (
            <g key={d.label}>
              {path && <path className={`bar ${dim ? 'dim' : ''}`} d={path} />}
              {i % showEvery === 0 && <text className="tick" x={cx} y={height - 6} textAnchor="middle">{d.label}</text>}
              <rect className="hit" x={padL + band * i} y={padT} width={band} height={innerH}
                onMouseEnter={() => setHover(i)} onMouseLeave={() => setHover(null)} />
            </g>
          )
        })}
      </svg>
      {hover !== null && data[hover] && (
        <div className="tooltip" style={{ left: padL + band * hover + band / 2, top: y(data[hover].value) }}>
          {tooltip(data[hover])}
        </div>
      )}
    </div>
  )
}

/** Single-series line with a 10% area wash, end dot and crosshair tooltip. */
export function LineChart({ points, height = 120, format, label }: {
  points: { t: number; v: number }[]
  height?: number
  format: (v: number) => string
  label: string
}) {
  const [ref, width] = useWidth<HTMLDivElement>()
  const [hover, setHover] = useState<number | null>(null)
  const padL = 44, padB = 20, padT = 10, padR = 8
  const innerW = Math.max(10, width - padL - padR)
  const innerH = height - padB - padT
  const max = niceMax(Math.max(...points.map((p) => p.v), 0))
  const n = points.length
  const x = (i: number) => padL + (n <= 1 ? innerW : (i / (n - 1)) * innerW)
  const y = (v: number) => padT + innerH - (v / max) * innerH
  const line = points.map((p, i) => `${i ? 'L' : 'M'}${x(i)},${y(p.v)}`).join(' ')
  const area = n > 1 ? `${line} L${x(n - 1)},${padT + innerH} L${x(0)},${padT + innerH} Z` : ''

  const onMove = (e: React.MouseEvent<SVGRectElement>) => {
    const rect = (e.target as SVGRectElement).getBoundingClientRect()
    const rel = (e.clientX - rect.left) / rect.width
    setHover(Math.max(0, Math.min(n - 1, Math.round(rel * (n - 1)))))
  }

  return (
    <div className="chart" ref={ref}>
      <svg width={width} height={height} role="img" aria-label={label}>
        {[0, 0.5, 1].map((f) => (
          <g key={f}>
            <line className={f === 0 ? 'baseline' : 'grid-line'} x1={padL} x2={width - padR} y1={y(f * max)} y2={y(f * max)} />
            <text className="tick" x={padL - 8} y={y(f * max) + 4} textAnchor="end">{compact(f * max)}</text>
          </g>
        ))}
        {n > 1 && <path className="area" d={area} />}
        {n > 1 && <path className="line" d={line} />}
        {n > 0 && <circle className="end-dot" cx={x(n - 1)} cy={y(points[n - 1].v)} r={4} />}
        {hover !== null && points[hover] && (
          <>
            <line className="crosshair" x1={x(hover)} x2={x(hover)} y1={padT} y2={padT + innerH} />
            <circle className="end-dot" cx={x(hover)} cy={y(points[hover].v)} r={4} />
          </>
        )}
        <rect className="hit" x={padL} y={padT} width={innerW} height={innerH} onMouseMove={onMove} onMouseLeave={() => setHover(null)} />
      </svg>
      {hover !== null && points[hover] && (
        <div className="tooltip" style={{ left: x(hover), top: y(points[hover].v) }}>
          <b>{format(points[hover].v)}</b>
          <div className="muted">{new Date(points[hover].t).toLocaleTimeString()}</div>
        </div>
      )}
    </div>
  )
}
