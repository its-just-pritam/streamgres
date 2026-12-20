// Typed client for the Streamgres broker. All calls go through /api, which the dev server
// (vite.config.ts) and nginx (Docker) both forward to the broker.

export const API = '/api'

export interface TopicMetadata {
  id: string
  topicName: string
  description?: string
  environment?: string
  partitions: number
  replicationFactor?: number
  retentionHours?: number
  cleanupPolicy?: string
  type?: string
  schemaType?: string
  schemaDefinition?: unknown
  ownerTeam?: string
  tags?: string[]
  createdAt?: string
  updatedAt?: string
}

/** [epoch seconds, value] */
export type SeriesPoint = [number, number]
export type PerfRange = '15m' | '1h' | '6h' | '24h'

export interface RefusalStat { key: string; label: string; total: number; points: SeriesPoint[] }

export interface BrokerHealth {
  cpu: SeriesPoint[]; cores: number
  heapUsed: SeriesPoint[]; heapMax: number
  dbActive: SeriesPoint[]; dbMax: number; dbPending: number; acquireMs: number
  grpcOpen: SeriesPoint[]
}

/** The Performance page, read by the broker from Prometheus. Latencies in ms; broker only for ADMIN. */
export interface Performance {
  range: PerfRange
  stepSeconds: number
  available: boolean
  message: string | null
  /** The topic the series are narrowed to; null for all topics */
  topic: string | null
  produced: SeriesPoint[]; delivered: SeriesPoint[]; lag: SeriesPoint[]
  ingestP50: SeriesPoint[]; ingestP95: SeriesPoint[]; ingestP99: SeriesPoint[]
  readP50: SeriesPoint[]; readP95: SeriesPoint[]; readP99: SeriesPoint[]
  producedTotal: number; producedPrevious: number
  errors: RefusalStat[]
  broker: BrokerHealth | null
}

export interface TopicSummary {
  name: string
  type: string
  partitions: number
  retentionHours: number | null
  cleanupPolicy: string | null
  environment: string | null
  description: string | null
  tags: string[]
  createdAt: string | null
  messages: number
  latestTimestamp: string | null
  consumerGroups: number
  totalLag: number
  liveMembers: number
}

export interface PartitionStats {
  partition: number
  earliestOffset: number | null
  latestOffset: number | null
  messages: number
  latestTimestamp: string | null
  sizeBytes: number | null
  available: boolean
}

export interface TopicStats {
  topic: TopicSummary
  totalSizeBytes: number
  partitions: PartitionStats[]
}

export interface Overview {
  user: string
  topics: number
  partitions: number
  messages: number
  consumerGroups: number
  liveSessions: number
  totalLag: number
  topicSummaries: TopicSummary[]
}

export interface GroupPartition {
  partition: number
  committedOffset: number
  latestOffset: number | null
  lag: number
  committedAt: string | null
  instanceId: string | null
  session: string | null
  lastHeartbeat: string | null
  live: boolean
}

export interface GroupStatus {
  name: string
  topic: string
  state: 'ACTIVE' | 'EMPTY' | 'REBALANCING'
  members: number
  totalLag: number
  partitions: GroupPartition[]
}

export interface LiveSession {
  topic: string
  consumerGroup: string
  partition: number
  instanceId: string
  session: string
  offset: number
  lastHeartbeat: string | null
  timeoutSeconds: number
  live: boolean
}

export interface BrowsedMessage {
  partition: number
  offset: number
  timestamp: string
  key: string | null
  value: string | null
  headers: string | null
  createdAt: string | null
}

export interface CreateTopicRequest {
  partitions: number
  retentionHours: number
  cleanupPolicy: 'delete' | 'compact'
  type: 'classic'
  replicationFactor?: number
  environment?: 'dev' | 'staging' | 'prod'
  description?: string
  ownerTeam?: string
  tags?: string[]
  schemaType?: 'json' | 'avro' | 'protobuf'
  schemaDefinition?: unknown
}

export interface ProduceMessage {
  messageKey?: string
  message: string
  timestamp?: string
  headers?: Record<string, string>
}

export interface Me {
  tenantId: string
  createdAt: string | null
  clientSecretCreatedAt: string | null
  hasPublicKey: boolean
}

/** Fired on window when the broker answers 401: the session is missing or has expired. */
export const UNAUTHORIZED_EVENT = 'sg:unauthorized'

export class ApiError extends Error {
  constructor(public status: number, message: string) {
    super(message)
  }
}

async function request<T>(path: string, init?: RequestInit): Promise<T> {
  const res = await fetch(API + path, {
    credentials: 'same-origin',
    ...init,
    headers: init?.body ? { 'Content-Type': 'application/json', ...init?.headers } : init?.headers,
  })
  const text = await res.text()
  if (!res.ok) {
    let message = text || res.statusText
    try {
      const parsed = JSON.parse(text)
      message = parsed.error ?? parsed.message ?? message
    } catch {
      /* plain-text error from the broker */
    }
    if (res.status === 401 && !path.startsWith('/auth/')) window.dispatchEvent(new Event(UNAUTHORIZED_EVENT))
    throw new ApiError(res.status, message)
  }
  if (!text) return undefined as T
  try {
    return JSON.parse(text) as T
  } catch {
    return text as T
  }
}

const u = (user: string) => `/user/${encodeURIComponent(user)}`
const t = (user: string, topic: string) => `${u(user)}/topic/${encodeURIComponent(topic)}`

export const api = {
  me: () => request<Me>('/auth/me'),
  login: (tenantId: string, password: string) =>
    request<{ tenantId: string }>('/auth/login', { method: 'POST', body: JSON.stringify({ tenantId, password }) }),
  register: (tenantId: string, password: string, publicKeyPem?: string) =>
    request<{ tenantId: string; clientSecret: string }>('/auth/register', {
      method: 'POST',
      body: JSON.stringify({ tenantId, password, publicKeyPem: publicKeyPem || undefined }),
    }),
  logout: () => request<void>('/auth/logout', { method: 'POST' }),
  rotateClientSecret: () => request<{ clientSecret: string; createdAt: string }>('/auth/client-secret', { method: 'POST' }),

  health: () => request<{ status: string }>('/actuator/health'),
  tenants: () => request<string[]>('/tenants'),
  overview: (user: string) => request<Overview>(`${u(user)}/overview`),
  sessions: (user: string) => request<LiveSession[]>(`${u(user)}/sessions`),
  performance: (user: string, range: PerfRange, topic?: string) =>
    request<Performance>(`${u(user)}/performance?range=${range}${topic ? `&topic=${encodeURIComponent(topic)}` : ''}`),

  topic: (user: string, topic: string) => request<TopicMetadata>(t(user, topic)),
  topicStats: (user: string, topic: string) => request<TopicStats>(`${t(user, topic)}/stats`),
  createTopic: (user: string, topic: string, body: CreateTopicRequest) =>
    request<string>(t(user, topic), { method: 'POST', body: JSON.stringify(body) }),
  deleteTopic: (user: string, topic: string, hard: boolean) =>
    request<string>(`${t(user, topic)}?hard=${hard}`, { method: 'DELETE' }),
  partitionFor: (user: string, topic: string, key: string) =>
    request<{ key: string; partition: number }>(`${t(user, topic)}/partition-for?key=${encodeURIComponent(key)}`),
  messages: (user: string, topic: string, opts: { partition?: number; from?: number; limit?: number }) => {
    const q = new URLSearchParams()
    if (opts.partition !== undefined) q.set('partition', String(opts.partition))
    if (opts.from !== undefined) q.set('from', String(opts.from))
    q.set('limit', String(opts.limit ?? 50))
    return request<{ partition: number | null; messages: BrowsedMessage[] }>(`${t(user, topic)}/messages?${q}`)
  },
  produce: (user: string, topic: string, messages: ProduceMessage[]) =>
    request<string>(`${u(user)}/ingest/${encodeURIComponent(topic)}`, { method: 'POST', body: JSON.stringify(messages) }),

  groups: (user: string, topic: string) => request<GroupStatus[]>(`${t(user, topic)}/groups`),
  createGroup: (user: string, topic: string, group: string) =>
    request<string>(`${t(user, topic)}/consumer/${encodeURIComponent(group)}`, { method: 'POST' }),
  deleteGroup: (user: string, topic: string, group: string) =>
    request<string>(`${t(user, topic)}/consumer/${encodeURIComponent(group)}`, { method: 'DELETE' }),
  resetOffsets: (
    user: string,
    topic: string,
    group: string,
    body: { partition?: number; position: 'earliest' | 'latest' | 'offset'; offset?: number },
  ) => request<GroupStatus>(`${t(user, topic)}/consumer/${encodeURIComponent(group)}/offsets`, { method: 'POST', body: JSON.stringify(body) }),

  liveUrl: (user: string, topic: string, group: string, opts: { instanceId: string; autoAck: boolean; pollMs: number }) =>
    `${API}${t(user, topic)}/consumer/${encodeURIComponent(group)}/live?instanceId=${encodeURIComponent(opts.instanceId)}&autoAck=${opts.autoAck}&pollMs=${opts.pollMs}`,
  liveAck: (user: string, body: { session: string; partition: number; offset: number }) =>
    request<{ connected: boolean }>(`${u(user)}/live/ack`, { method: 'POST', body: JSON.stringify(body) }),
  liveStop: (user: string, instanceId: string) =>
    request<{ stopped: boolean }>(`${u(user)}/live/${encodeURIComponent(instanceId)}/stop`, { method: 'POST' }),
}

/**
 * A copy-pasteable curl for the same call, pointed at the broker directly. Ingestion authenticates
 * with the tenant's client secret; everything else with a session token from /auth/login.
 */
export function curl(method: string, path: string, body?: unknown): string {
  const base = 'http://localhost:8080'
  let cmd = `curl -X ${method} '${base}${path}'`
  cmd += path.includes('/ingest/')
    ? ` \\\n  -H "X-Client-Secret: $STREAMGRES_CLIENT_SECRET"`
    : ` \\\n  -H "Authorization: Bearer $STREAMGRES_TOKEN"`
  if (body !== undefined) {
    cmd += ` \\\n  -H 'Content-Type: application/json' \\\n  -d '${JSON.stringify(body, null, 2).replace(/'/g, "'\\''")}'`
  }
  return cmd
}
export const paths = { u, t }
