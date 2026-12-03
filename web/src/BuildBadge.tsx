import { useEffect, useState } from 'react'
import { fetchBuildInfo, type BuildInfo } from './api'

export default function BuildBadge() {
  const [build, setBuild] = useState<BuildInfo | null>(null)
  const [error, setError] = useState<string | null>(null)

  useEffect(() => {
    let active = true
    let request: AbortController | null = null
    const refresh = async () => {
      request?.abort()
      const controller = new AbortController()
      request = controller
      try {
        const next = await fetchBuildInfo(controller.signal)
        if (active) {
          setBuild(next)
          setError(null)
        }
      } catch (cause) {
        if (active && !controller.signal.aborted) {
          setBuild(null)
          setError(cause instanceof Error ? cause.message : 'Build metadata unavailable')
        }
      } finally {
        if (request === controller) request = null
      }
    }
    void refresh()
    const timer = window.setInterval(refresh, 30_000)
    return () => {
      active = false
      window.clearInterval(timer)
      request?.abort()
    }
  }, [])

  const unverified = build?.git_sha === 'unknown'
  const warning = build?.dirty || unverified || error !== null
  const details = build
    ? `Version: ${build.version}\nCommit: ${build.git_sha_full}\nDirty: ${build.dirty}\nBuilt: ${build.build_time}\nProfile: ${build.profile}\nTarget: ${build.target}`
    : error ? `Build metadata unavailable: ${error}` : 'Loading build metadata'

  return (
    <div className="mt-4 border-t border-line pt-3" role="status" aria-live="polite" title={details}>
      <span className={`inline-flex max-w-full items-center gap-2 rounded border px-2 py-1 font-mono text-[10px] ${warning ? 'border-amber-400/40 bg-amber-400/10 text-amber-200' : 'border-line text-slate-400'}`}>
        <span>commit: {build?.git_sha ?? (error ? 'unavailable' : 'loading')}</span>
        {build?.dirty && <strong className="text-[9px] tracking-wide">DIRTY</strong>}
      </span>
      {build && <div className="mt-1.5 font-mono text-[10px] text-slate-500">v{build.version} · {build.profile}</div>}
      {(build?.dirty || unverified || error) && (
        <div className="mt-1.5 text-[10px] text-amber-200/90">
          {build?.dirty ? 'Uncommitted source changes' : unverified ? 'Source commit unknown' : 'Build metadata unavailable'}
        </div>
      )}
    </div>
  )
}
