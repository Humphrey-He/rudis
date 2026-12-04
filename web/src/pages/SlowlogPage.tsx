import { useEffect, useState } from 'react'
import { Activity, Clock3, RefreshCw, Timer, Trash2 } from 'lucide-react'
import { api, type SlowlogEntry } from '../api'
import { EmptyState, PageHeading } from '../components'

type SlowlogResponse = { entries: SlowlogEntry[]; threshold_micros: number }

export default function SlowlogPage() {
  const [entries, setEntries] = useState<SlowlogEntry[]>([])
  const [threshold, setThreshold] = useState(10_000)
  const [loading, setLoading] = useState(true)
  const [changingThreshold, setChangingThreshold] = useState(false)
  const [clearing, setClearing] = useState(false)
  const [error, setError] = useState('')

  const refresh = async () => {
    setLoading(true)
    setError('')
    try {
      const result = await api<SlowlogResponse>('/api/slowlog', { cache: 'no-store' })
      setEntries(result.entries)
      setThreshold(result.threshold_micros)
    } catch (reason) {
      setError(reason instanceof Error ? reason.message : 'Could not load slowlog')
    } finally {
      setLoading(false)
    }
  }

  const changeThreshold = async (thresholdMicros: number) => {
    setChangingThreshold(true)
    setError('')
    try {
      const result = await api<{ threshold_micros: number }>('/api/slowlog/config', {
        method: 'PUT',
        body: JSON.stringify({ threshold_micros: thresholdMicros }),
      })
      setThreshold(result.threshold_micros)
      await refresh()
    } catch (reason) {
      setError(reason instanceof Error ? reason.message : 'Could not update the threshold')
    } finally {
      setChangingThreshold(false)
    }
  }

  const clearEntries = async () => {
    setClearing(true)
    setError('')
    try {
      const result = await api<{ cleared: boolean; threshold_micros: number }>('/api/slowlog', { method: 'DELETE' })
      if (result.cleared) setEntries([])
      setThreshold(result.threshold_micros)
    } catch (reason) {
      setError(reason instanceof Error ? reason.message : 'Could not clear slowlog')
    } finally {
      setClearing(false)
    }
  }

  useEffect(() => { void refresh() }, [])

  return (
    <>
      <PageHeading
        eyebrow="Latency monitor"
        title="Slowlog"
        description="Recent commands that exceeded the configured execution threshold."
        action={<div className="flex items-center gap-2"><button onClick={() => void clearEntries()} disabled={clearing || entries.length === 0} className="button-secondary disabled:cursor-not-allowed disabled:opacity-40"><Trash2 size={14} /> Clear</button><button onClick={() => void refresh()} disabled={loading} className="button-secondary disabled:cursor-not-allowed disabled:opacity-60"><RefreshCw size={14} className={loading ? 'animate-spin' : ''} /> Refresh</button></div>}
      />
      <div className="mb-5 flex flex-wrap items-center gap-3">
        <div className="inline-flex items-center gap-2 rounded-lg border border-line bg-panel px-3 py-2 font-mono text-[11px] text-slate-500"><Timer size={14} className="text-amber-300" /> Threshold <span className="text-slate-300">{formatThreshold(threshold)}</span></div>
        <div className="inline-flex items-center gap-2 rounded-lg border border-line bg-panel px-3 py-2 font-mono text-[11px] text-slate-500"><Activity size={14} className="text-accent" /> Captured <span className="text-slate-300">{entries.length}</span></div>
        <span className="text-[11px] text-slate-700">Most recent entries first</span>
      </div>

      <div className="mb-5 flex flex-wrap items-center gap-2">
        <span className="mr-1 text-[11px] text-slate-600">Threshold</span>
        {[100, 1_000, 10_000].map((value) => {
          const selected = threshold === value
          return <button key={value} onClick={() => void changeThreshold(value)} disabled={changingThreshold || selected} className={`rounded-md border px-3 py-1.5 font-mono text-[11px] transition disabled:cursor-default ${selected ? 'border-accent/30 bg-accent/10 text-accent' : 'border-line bg-panel text-slate-400 hover:border-slate-600 hover:text-slate-200 disabled:opacity-60'}`}>{formatThreshold(value)}</button>
        })}
        {changingThreshold && <span className="text-[10px] text-slate-600">Updating…</span>}
      </div>

      <section className="overflow-hidden rounded-xl border border-line bg-panel">
        <div className="grid grid-cols-[90px_minmax(160px,1fr)_180px_150px] gap-4 border-b border-line bg-white/[0.015] px-5 py-3 font-mono text-[10px] uppercase tracking-[0.12em] text-slate-600">
          <span>ID</span><span>Command</span><span>Timestamp</span><span>Duration</span>
        </div>
        {error && <div className="border-b border-rose-900/40 bg-rose-950/20 px-5 py-3 text-xs text-rose-300">{error}</div>}
        {entries.map((entry) => (
          <div key={entry.id} className="grid grid-cols-[90px_minmax(160px,1fr)_180px_150px] items-center gap-4 border-b border-line/70 px-5 py-4 last:border-0">
            <span className="font-mono text-[11px] text-slate-600">#{entry.id}</span>
            <div className="flex min-w-0 items-center gap-2"><span className="h-1.5 w-1.5 shrink-0 rounded-full bg-amber-300" /><code className="truncate rounded bg-[#080c11] px-2 py-1 font-mono text-[11px] text-amber-200">{entry.command || 'unknown'}</code></div>
            <span className="inline-flex items-center gap-2 font-mono text-[10px] text-slate-500"><Clock3 size={12} />{new Date(entry.timestamp_ms).toLocaleString()}</span>
            <span className="font-mono text-[11px] text-rose-300">{(entry.duration_micros / 1000).toFixed(2)} ms</span>
          </div>
        ))}
        {!loading && entries.length === 0 && !error && <EmptyState icon={Timer} title="No slow commands" detail="Commands taking longer than the threshold will appear here." />}
        {loading && entries.length === 0 && <div className="h-24 animate-pulse" />}
      </section>
    </>
  )
}

function formatThreshold(microseconds: number): string {
  if (microseconds < 1000) return `${microseconds} μs`
  const milliseconds = microseconds / 1000
  return `${Number.isInteger(milliseconds) ? milliseconds.toFixed(0) : milliseconds.toFixed(1)} ms`
}
