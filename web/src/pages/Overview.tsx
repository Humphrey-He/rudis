import {
  Activity,
  ArrowDownRight,
  ArrowUpRight,
  CircleGauge,
  Database,
  HardDrive,
  Layers3,
} from 'lucide-react'
import { PageHeading } from '../components'
import { formatBytes, type Metrics } from '../api'
import { useI18n } from '../i18n'

type Point = { time: string; qps: number }

export default function Overview({ metrics, history }: { metrics: Metrics | null; history: Point[] }) {
  const { t } = useI18n()
  const totalKeys = metrics?.shards.reduce((total, shard) => total + shard.keys, 0) ?? 0
  const cards = [
    { label: t('overview.totalKeys'), value: totalKeys.toLocaleString(), meta: t('overview.acrossShards'), icon: Database, accent: 'text-sky-300', tone: 'bg-sky-300/10' },
    { label: t('overview.memoryUsed'), value: formatBytes(metrics?.memory_bytes ?? 0), meta: t('overview.estimatedStorage'), icon: HardDrive, accent: 'text-violet-300', tone: 'bg-violet-300/10' },
    { label: t('overview.hitRate'), value: `${(metrics?.hit_rate ?? 0).toFixed(1)}%`, meta: `${(metrics?.keyspace_hits ?? 0).toLocaleString()} ${t('overview.hits')}`, icon: CircleGauge, accent: 'text-accent', tone: 'bg-accent/10' },
    { label: t('overview.connections'), value: (metrics?.active_connections ?? 0).toLocaleString(), meta: `${(metrics?.total_commands ?? 0).toLocaleString()} ${t('overview.totalCommands')}`, icon: Activity, accent: 'text-amber-300', tone: 'bg-amber-300/10' },
  ]
  const maxKeys = Math.max(1, ...(metrics?.shards.map((shard) => shard.keys) ?? [1]))

  return (
    <>
      <PageHeading eyebrow={t('overview.eyebrow')} title={t('overview.title')} description={t('overview.description')} />

      <div className="grid gap-4 sm:grid-cols-2 xl:grid-cols-4">
        {cards.map(({ label, value, meta, icon: Icon, accent, tone }) => (
          <section key={label} className="rounded-xl border border-line bg-panel p-5">
            <div className="flex items-start justify-between">
              <div className="text-[12px] text-slate-500">{label}</div>
              <div className={`grid h-8 w-8 place-items-center rounded-lg ${tone} ${accent}`}><Icon size={16} strokeWidth={1.8} /></div>
            </div>
            <div className="mt-4 text-[25px] font-semibold tracking-tight text-white">{value}</div>
            <div className="mt-1.5 text-[11px] text-slate-600">{meta}</div>
          </section>
        ))}
      </div>

      <div className="mt-5 grid gap-5 xl:grid-cols-[minmax(0,1.7fr)_minmax(350px,1fr)]">
        <section className="rounded-xl border border-line bg-panel p-5">
          <div className="flex items-center justify-between">
            <div>
              <div className="text-[13px] font-medium text-slate-200">{t('overview.commandThroughput')}</div>
              <div className="mt-1 text-[11px] text-slate-600">{t('overview.commandsPerSecond')}</div>
            </div>
            <div className="flex items-center gap-2 rounded-md border border-accent/15 bg-accent/[0.06] px-2.5 py-1.5 font-mono text-[11px] text-accent">
              <span className="h-1.5 w-1.5 rounded-full bg-accent" />
              {(metrics?.qps ?? 0).toFixed(1)} QPS
            </div>
          </div>
          <div className="mt-5 h-[255px] w-full"><QpsChart data={history} /></div>
        </section>

        <section className="rounded-xl border border-line bg-panel p-5">
          <div className="flex items-center justify-between">
            <div>
              <div className="text-[13px] font-medium text-slate-200">{t('overview.shardDistribution')}</div>
              <div className="mt-1 text-[11px] text-slate-600">{metrics?.shards.length ?? 64} {t('overview.storagePartitions')}</div>
            </div>
            <Layers3 size={16} className="text-slate-600" />
          </div>
          <div className="mt-5 h-[255px] w-full"><ShardChart shards={metrics?.shards ?? []} maxKeys={maxKeys} /></div>
        </section>
      </div>

      <div className="mt-5 grid gap-4 md:grid-cols-3">
        <div className="flex items-center justify-between rounded-xl border border-line bg-panel px-5 py-4">
          <div><div className="text-[11px] text-slate-600">{t('overview.keyspaceHits')}</div><div className="mt-1.5 font-mono text-sm text-slate-200">{(metrics?.keyspace_hits ?? 0).toLocaleString()}</div></div>
          <ArrowUpRight size={16} className="text-accent/70" />
        </div>
        <div className="flex items-center justify-between rounded-xl border border-line bg-panel px-5 py-4">
          <div><div className="text-[11px] text-slate-600">{t('overview.keyspaceMisses')}</div><div className="mt-1.5 font-mono text-sm text-slate-200">{(metrics?.keyspace_misses ?? 0).toLocaleString()}</div></div>
          <ArrowDownRight size={16} className="text-amber-300/70" />
        </div>
        <div className="flex items-center justify-between rounded-xl border border-line bg-panel px-5 py-4">
          <div><div className="text-[11px] text-slate-600">{t('overview.persistence')}</div><div className="mt-1.5 font-mono text-sm text-slate-200">{metrics?.aof_enabled ? t('overview.aofEnabled') : t('overview.aofDisabled')}</div></div>
          <div className={`h-2 w-2 rounded-full ${metrics?.aof_enabled ? 'bg-accent' : 'bg-slate-600'}`} />
        </div>
      </div>
    </>
  )
}

function QpsChart({ data }: { data: Point[] }) {
  const { t } = useI18n()
  const width = 720
  const left = 46
  const right = 12
  const top = 12
  const bottom = 30
  const plotWidth = width - left - right
  const plotHeight = 240 - top - bottom
  const maxQps = Math.max(1, ...data.map((point) => point.qps))
  const coordinates = data.map((point, index) => ({
    ...point,
    x: left + (data.length < 2 ? plotWidth : (index / (data.length - 1)) * plotWidth),
    y: top + plotHeight - (point.qps / maxQps) * plotHeight,
  }))
  const line = coordinates.map((point) => `${point.x},${point.y}`).join(' ')
  const tickIndexes = data.length < 2
    ? [0]
    : Array.from({ length: Math.min(6, data.length) }, (_, index) => Math.round(index * (data.length - 1) / (Math.min(6, data.length) - 1)))

  return (
    <svg role="img" aria-label={t('overview.commandThroughputChart')} viewBox="0 0 720 240" preserveAspectRatio="none" className="h-full w-full">
      {[0, 1, 2, 3, 4].map((step) => {
        const y = top + (plotHeight / 4) * step
        const value = (maxQps * (4 - step)) / 4
        return <g key={step}><line x1={left} x2={width - right} y1={y} y2={y} stroke="#202b37" strokeDasharray="3 5" /><text x={left - 9} y={y + 3} textAnchor="end" fill="#687789" fontSize="10">{value.toFixed(value < 10 ? 1 : 0)}</text></g>
      })}
      {line && <polyline points={line} fill="none" stroke="#48d6a0" strokeWidth="2" vectorEffect="non-scaling-stroke" strokeLinejoin="round" strokeLinecap="round" />}
      {coordinates.map((point, index) => index === coordinates.length - 1 && (
        <g key={`${point.time}-${index}`}><circle cx={point.x} cy={point.y} r="4" fill="#48d6a0" stroke="#101720" strokeWidth="2" vectorEffect="non-scaling-stroke" /><title>{point.time} · {point.qps.toFixed(2)} ops/s</title></g>
      ))}
      {tickIndexes.map((index) => <text key={index} x={coordinates[index]?.x ?? left} y={232} textAnchor="middle" fill="#687789" fontSize="10">{coordinates[index]?.time}</text>)}
    </svg>
  )
}

function ShardChart({ shards, maxKeys }: {
  shards: { index: number; keys: number; memory_bytes: number }[]
  maxKeys: number
}) {
  const { t } = useI18n()
  const width = 720
  const left = 42
  const right = 8
  const top = 12
  const bottom = 30
  const plotWidth = width - left - right
  const plotHeight = 240 - top - bottom
  const stride = Math.max(1, Math.ceil(shards.length / 8))

  return (
    <svg role="img" aria-label={t('overview.keyCountChart')} viewBox="0 0 720 240" preserveAspectRatio="none" className="h-full w-full">
      {[0, 1, 2, 3, 4].map((step) => {
        const y = top + (plotHeight / 4) * step
        const value = Math.round((maxKeys * (4 - step)) / 4)
        return <g key={step}><line x1={left} x2={width - right} y1={y} y2={y} stroke="#202b37" strokeDasharray="3 5" /><text x={left - 8} y={y + 3} textAnchor="end" fill="#687789" fontSize="10">{value}</text></g>
      })}
      {shards.map((shard, index) => {
        const slot = plotWidth / Math.max(1, shards.length)
        const barWidth = Math.max(2, Math.min(13, slot * 0.68))
        const barHeight = (shard.keys / maxKeys) * plotHeight
        const x = left + slot * index + (slot - barWidth) / 2
        const y = top + plotHeight - barHeight
        return <g key={shard.index}><rect x={x} y={y} width={barWidth} height={Math.max(1, barHeight)} rx="2" fill={shard.keys === maxKeys ? '#48d6a0' : '#2f8e76'} fillOpacity={shard.keys === 0 ? 0.25 : 0.86}><title>{t('overview.shard')} {shard.index} · {shard.keys.toLocaleString()} {t('overview.keys')} · {formatBytes(shard.memory_bytes)}</title></rect>{index % stride === 0 && <text x={x + barWidth / 2} y="232" textAnchor="middle" fill="#687789" fontSize="9">{shard.index}</text>}</g>
      })}
    </svg>
  )
}
