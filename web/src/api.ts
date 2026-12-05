export type Metrics = {
  qps: number
  total_commands: number
  memory_bytes: number
  keyspace_hits: number
  keyspace_misses: number
  hit_rate: number
  active_connections: number
  aof_enabled: boolean
  aof_status: string
  shards: { index: number; keys: number; memory_bytes: number }[]
}

export type NamespaceStat = {
  namespace: string
  namespace_hex: string
  read_qps: number
  write_qps: number
  qps: number
  qps_share: number
  reads: number
  writes: number
  keys: number
  memory_bytes: number
  overflow: boolean
}

export type NamespaceResponse = {
  namespaces: NamespaceStat[]
}

export type BuildInfo = Readonly<{
  version: string
  git_sha: string
  git_sha_full: string
  dirty: boolean
  build_time: string
  profile: string
  target: string
}>

export type KeySummary = {
  key: string
  type: 'string' | 'hash' | 'list' | 'set' | 'zset'
  ttl_ms: number
  size_bytes: number
}

export type KeyRecord = KeySummary & {
  value: string | Record<string, string> | string[] | { member: string; member_hex: string; score: number }[]
}

export type SlowlogEntry = {
  id: number
  timestamp_ms: number
  duration_micros: number
  command: string
}

export async function api<T>(path: string, init?: RequestInit): Promise<T> {
  const response = await fetch(path, {
    ...init,
    headers: { 'Content-Type': 'application/json', ...init?.headers },
  })
  const body = await response.json().catch(() => ({}))
  if (!response.ok) throw new Error(body.error ?? `Request failed (${response.status})`)
  return body as T
}

export async function fetchBuildInfo(signal?: AbortSignal): Promise<BuildInfo> {
  const value = await api<unknown>('/api/overview', { signal, cache: 'no-store' })
  if (value === null || typeof value !== 'object') {
    throw new Error('Invalid build metadata response')
  }
  const build = value as Record<string, unknown>
  const fields = ['version', 'git_sha', 'git_sha_full', 'build_time', 'profile', 'target'] as const
  if (typeof build.dirty !== 'boolean' || fields.some((field) => typeof build[field] !== 'string' || build[field] === '')) {
    throw new Error('Incomplete build metadata response')
  }
  return value as BuildInfo
}

export function formatBytes(bytes: number): string {
  if (bytes < 1024) return `${bytes} B`
  const units = ['KB', 'MB', 'GB', 'TB']
  let value = bytes / 1024
  let unit = 0
  while (value >= 1024 && unit < units.length - 1) {
    value /= 1024
    unit += 1
  }
  return `${value.toFixed(value >= 100 ? 0 : 1)} ${units[unit]}`
}

export function formatTtl(ttlMs: number): string {
  if (ttlMs < 0) return 'Persistent'
  if (ttlMs < 1000) return `${ttlMs} ms`
  const seconds = Math.floor(ttlMs / 1000)
  if (seconds < 60) return `${seconds}s`
  const minutes = Math.floor(seconds / 60)
  if (minutes < 60) return `${minutes}m ${seconds % 60}s`
  const hours = Math.floor(minutes / 60)
  return `${hours}h ${minutes % 60}m`
}
