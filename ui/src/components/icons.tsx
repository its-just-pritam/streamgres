// Small inline icon set (stroke icons, 16px default)
type P = { size?: number }
const base = (size = 16) => ({
  width: size, height: size, viewBox: '0 0 24 24', fill: 'none', stroke: 'currentColor',
  strokeWidth: 2, strokeLinecap: 'round' as const, strokeLinejoin: 'round' as const, 'aria-hidden': true,
})
export const IconOverview = ({ size }: P) => <svg {...base(size)}><rect x="3" y="3" width="7" height="9" rx="1.5" /><rect x="14" y="3" width="7" height="5" rx="1.5" /><rect x="14" y="12" width="7" height="9" rx="1.5" /><rect x="3" y="16" width="7" height="5" rx="1.5" /></svg>
export const IconTopics = ({ size }: P) => <svg {...base(size)}><path d="M4 6h16M4 12h16M4 18h10" /></svg>
export const IconProduce = ({ size }: P) => <svg {...base(size)}><path d="M22 2 11 13" /><path d="M22 2 15 22l-4-9-9-4 20-7z" /></svg>
export const IconGroups = ({ size }: P) => <svg {...base(size)}><circle cx="9" cy="8" r="3.5" /><path d="M2.5 20a6.5 6.5 0 0 1 13 0" /><path d="M16 4.5a3.5 3.5 0 0 1 0 7" /><path d="M18.5 20a6.5 6.5 0 0 0-3-5.5" /></svg>
export const IconPerformance = ({ size }: P) => <svg {...base(size)}><path d="M12 14l4-4" /><path d="M3.3 19a10 10 0 1 1 17.4 0" /></svg>
export const IconLive = ({ size }: P) => <svg {...base(size)}><path d="M2 12h4l3-8 6 16 3-8h4" /></svg>
export const IconDocs = ({ size }: P) => <svg {...base(size)}><path d="M4 4.5A2.5 2.5 0 0 1 6.5 2H20v17H6.5A2.5 2.5 0 0 0 4 21.5z" /><path d="M4 21.5A2.5 2.5 0 0 1 6.5 19H20v3H6.5" /></svg>
export const IconPlus = ({ size }: P) => <svg {...base(size)}><path d="M12 5v14M5 12h14" /></svg>
export const IconTrash = ({ size }: P) => <svg {...base(size)}><path d="M3 6h18M8 6V4h8v2M6 6l1 14h10l1-14" /></svg>
export const IconRefresh = ({ size }: P) => <svg {...base(size)}><path d="M21 12a9 9 0 1 1-3-6.7L21 8" /><path d="M21 3v5h-5" /></svg>
export const IconCopy = ({ size }: P) => <svg {...base(size)}><rect x="9" y="9" width="12" height="12" rx="2" /><path d="M5 15V5a2 2 0 0 1 2-2h10" /></svg>
export const IconCheck = ({ size }: P) => <svg {...base(size)}><path d="M20 6 9 17l-5-5" /></svg>
export const IconX = ({ size }: P) => <svg {...base(size)}><path d="M18 6 6 18M6 6l12 12" /></svg>
export const IconSun = ({ size }: P) => <svg {...base(size)}><circle cx="12" cy="12" r="4" /><path d="M12 2v2M12 20v2M4.9 4.9l1.4 1.4M17.7 17.7l1.4 1.4M2 12h2M20 12h2M4.9 19.1l1.4-1.4M17.7 6.3l1.4-1.4" /></svg>
export const IconMoon = ({ size }: P) => <svg {...base(size)}><path d="M21 12.8A9 9 0 1 1 11.2 3a7 7 0 0 0 9.8 9.8z" /></svg>
export const IconPlay = ({ size }: P) => <svg {...base(size)}><path d="M6 4l14 8-14 8z" /></svg>
export const IconStop = ({ size }: P) => <svg {...base(size)}><rect x="6" y="6" width="12" height="12" rx="1.5" /></svg>
export const IconPause = ({ size }: P) => <svg {...base(size)}><path d="M8 5v14M16 5v14" /></svg>
export const IconAlert = ({ size }: P) => <svg {...base(size)}><path d="M12 9v4M12 17h.01" /><path d="M10.3 3.9 1.8 18a2 2 0 0 0 1.7 3h17a2 2 0 0 0 1.7-3L13.7 3.9a2 2 0 0 0-3.4 0z" /></svg>
export const IconRewind = ({ size }: P) => <svg {...base(size)}><path d="M11 19 2 12l9-7v14zM22 19l-9-7 9-7v14z" /></svg>
export const IconTerminal = ({ size }: P) => <svg {...base(size)}><path d="m4 17 6-5-6-5M12 19h8" /></svg>
export const IconChevron = ({ size, open }: P & { open?: boolean }) => (
  <svg {...base(size)} style={{ transform: open ? 'rotate(90deg)' : undefined, transition: 'transform .15s' }}><path d="m9 18 6-6-6-6" /></svg>
)
export const IconUser = ({ size }: P) => <svg {...base(size)}><circle cx="12" cy="8" r="4" /><path d="M4 21a8 8 0 0 1 16 0" /></svg>
export const IconLogout = ({ size }: P) => <svg {...base(size)}><path d="M9 21H5a2 2 0 0 1-2-2V5a2 2 0 0 1 2-2h4" /><path d="m16 17 5-5-5-5M21 12H9" /></svg>
export const IconExternal = ({ size }: P) => <svg {...base(size)}><path d="M14 4h6v6" /><path d="M20 4 10 14" /><path d="M18 14v5a1 1 0 0 1-1 1H5a1 1 0 0 1-1-1V7a1 1 0 0 1 1-1h5" /></svg>
export const IconSidebar = ({ size }: P) => <svg {...base(size)}><rect x="3" y="4" width="18" height="16" rx="2" /><path d="M9 4v16" /></svg>
export const IconInfo = ({ size }: P) => <svg {...base(size)}><circle cx="12" cy="12" r="9" /><path d="M12 11v5M12 8h.01" /></svg>
export const IconSearch = ({ size }: P) => <svg {...base(size)}><circle cx="11" cy="11" r="7" /><path d="m20 20-3.5-3.5" /></svg>
