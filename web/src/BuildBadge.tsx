import { useEffect, useState } from 'react'
import { fetchBuildInfo, type BuildInfo } from './api'
import { useI18n } from './i18n'

export default function BuildBadge() {
  const { t } = useI18n()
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
          setError(cause instanceof Error ? cause.message : t('build.metadataUnavailable'))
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
  }, [t])

  const unverified = build?.git_sha === 'unknown'
  const warning = build?.dirty || unverified || error !== null
  const details = build
    ? `${t('build.version')}: ${build.version}\n${t('build.commit')}: ${build.git_sha_full}\n${t('build.dirty')}: ${build.dirty}\n${t('build.built')}: ${build.build_time}\n${t('build.profile')}: ${build.profile}\n${t('build.target')}: ${build.target}`
    : error ? `${t('build.unavailable')}: ${error}` : t('build.loading')

  return (
    <div className="mt-4 border-t border-line pt-3" role="status" aria-live="polite" title={details}>
      <span className={`inline-flex max-w-full items-center gap-2 rounded border px-2 py-1 font-mono text-[10px] ${warning ? 'border-amber-400/40 bg-amber-400/10 text-amber-200' : 'border-line text-slate-400'}`}>
        <span>{t('build.commit').toLowerCase()}: {build?.git_sha ?? (error ? t('build.unavailable').toLowerCase() : t('build.loading').toLowerCase())}</span>
        {build?.dirty && <strong className="text-[9px] tracking-wide">DIRTY</strong>}
      </span>
      {build && <div className="mt-1.5 font-mono text-[10px] text-slate-500">v{build.version} · {build.profile}</div>}
      {(build?.dirty || unverified || error) && (
        <div className="mt-1.5 text-[10px] text-amber-200/90">
          {build?.dirty ? t('build.dirty') : unverified ? t('build.sourceUnknown') : t('build.metadataUnavailable')}
        </div>
      )}
    </div>
  )
}
