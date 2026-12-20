/**
 * Animated backdrop for the landing page: slowly drifting colour glows, a faint grid, and wavy
 * "streams" with message dots travelling along them. Purely decorative: fixed behind the content,
 * ignored by assistive technology and frozen when the user prefers reduced motion.
 */
const STREAMS = Array.from({ length: 8 }, (_, i) => {
  const y = 90 + i * 100
  const a = i % 2 ? 46 : -38 // alternate the wave direction so the lines don't run parallel
  return {
    d: `M-120 ${y} C 260 ${y - a}, 520 ${y + a}, 820 ${y} S 1320 ${y - a}, 1580 ${y + a / 2}`,
    duration: 9 + ((i * 7) % 9), // 9–17 s, so the dots never line up
    delay: -i * 1.7,
  }
})

export default function LandingBackground() {
  return (
    <div className="ld-bg" aria-hidden>
      <div className="ld-bg-glow ld-bg-glow-1" />
      <div className="ld-bg-glow ld-bg-glow-2" />
      <div className="ld-bg-glow ld-bg-glow-3" />
      <div className="ld-bg-grid" />
      <svg className="ld-bg-streams" viewBox="0 0 1440 900" preserveAspectRatio="xMidYMid slice">
        {STREAMS.map((s, i) => (
          <g key={i}>
            <path d={s.d} className="ld-bg-line" />
            <path d={s.d} className="ld-bg-dots"
              style={{ animationDuration: `${s.duration}s`, animationDelay: `${s.delay}s` }} />
          </g>
        ))}
      </svg>
    </div>
  )
}
