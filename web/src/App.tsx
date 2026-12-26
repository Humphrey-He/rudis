import { lazy, Suspense, useEffect, useState } from 'react'
import {
  Activity,
  Boxes,
  Database,
  Gauge,
  Languages,
  TerminalSquare,
  Timer,
} from 'lucide-react'
import { api, type Metrics } from './api'
import BuildBadge from './BuildBadge'
import { useI18n } from './i18n'

const Overview = lazy(() => import('./pages/Overview'))
const KeyBrowser = lazy(() => import('./pages/KeyBrowser'))
const ConsolePage = lazy(() => import('./pages/ConsolePage'))
const SlowlogPage = lazy(() => import('./pages/SlowlogPage'))

type Page = 'overview' | 'keys' | 'console' | 'slowlog'
type Point = { time: string; qps: number }

const navigation: { id: Page; labelKey: 'nav.overview' | 'nav.keys' | 'nav.console' | 'nav.slowlog'; icon: typeof Gauge }[] = [
  { id: 'overview', labelKey: 'nav.overview', icon: Gauge },
  { id: 'keys', labelKey: 'nav.keys', icon: Database },
  { id: 'console', labelKey: 'nav.console', icon: TerminalSquare },
  { id: 'slowlog', labelKey: 'nav.slowlog', icon: Timer },
]

const pageTitleKeys: Record<Page, 'nav.overview' | 'nav.keys' | 'nav.console' | 'nav.slowlog'> = {
  overview: 'nav.overview',
  keys: 'nav.keys',
  console: 'nav.console',
  slowlog: 'nav.slowlog',
}

export default function App() {
  const { language, t, toggleLanguage } = useI18n()
  const [page, setPage] = useState<Page>('overview')
  const [metrics, setMetrics] = useState<Metrics | null>(null)
  const [history, setHistory] = useState<Point[]>([])
  const [online, setOnline] = useState(false)

  useEffect(() => {
    let active = true
    const refresh = async () => {
      try {
        const next = await api<Metrics>('/api/metrics')
        if (!active) return
        setMetrics(next)
        setOnline(true)
        setHistory((points) => [
          ...points.slice(-29),
          { time: new Date().toLocaleTimeString(language, { minute: '2-digit', second: '2-digit' }), qps: next.qps },
        ])
      } catch {
        if (active) setOnline(false)
      }
    }
    void refresh()
    const timer = window.setInterval(refresh, 2000)
    return () => {
      active = false
      window.clearInterval(timer)
    }
  }, [language])

  return (
    <div className="min-h-screen bg-ink text-slate-100">
      <aside className="fixed inset-y-0 left-0 z-20 flex w-[232px] flex-col border-r border-line bg-[#0b1017]">
        <div className="flex h-[76px] items-center gap-3 border-b border-line px-6">
          <div className="grid h-9 w-9 place-items-center rounded-xl bg-accent/10 text-accent ring-1 ring-accent/20">
            <Boxes size={20} strokeWidth={1.8} />
          </div>
          <div>
            <div className="text-[15px] font-semibold tracking-wide">rudis</div>
            <div className="mt-0.5 font-mono text-[10px] uppercase tracking-[0.18em] text-muted">{t('brand.admin')}</div>
          </div>
        </div>

        <div className="px-4 pt-7">
          <div className="mb-3 px-3 text-[10px] font-semibold uppercase tracking-[0.18em] text-slate-600">{t('workspace')}</div>
          <nav className="space-y-1">
            {navigation.map(({ id, labelKey, icon: Icon }) => {
              const selected = page === id
              return (
                <button
                  key={id}
                  onClick={() => setPage(id)}
                  className={`group flex w-full items-center gap-3 rounded-lg px-3 py-2.5 text-left text-[13px] transition ${selected ? 'bg-accent/10 text-accent' : 'text-slate-400 hover:bg-white/[0.04] hover:text-slate-100'}`}
                >
                  <Icon size={17} strokeWidth={1.8} className={selected ? 'text-accent' : 'text-slate-500 group-hover:text-slate-300'} />
                  <span>{t(labelKey)}</span>
                  {id === 'slowlog' && <span className="ml-auto h-1.5 w-1.5 rounded-full bg-amber-400/80" />}
                </button>
              )
            })}
          </nav>
        </div>

        <div className="mt-auto border-t border-line p-5">
          <div className="flex items-center gap-2.5">
            <span className={`relative flex h-2 w-2 ${online ? 'text-accent' : 'text-rose-400'}`}>
              {online && <span className="absolute inline-flex h-full w-full animate-ping rounded-full bg-current opacity-40" />}
              <span className="relative inline-flex h-2 w-2 rounded-full bg-current" />
            </span>
            <span className="font-mono text-[11px] text-slate-400">{online ? t('status.serverConnected') : t('status.serverUnavailable')}</span>
          </div>
          <div className="mt-2 pl-4 font-mono text-[10px] text-slate-600">127.0.0.1 · rudis</div>
          <BuildBadge />
        </div>
      </aside>

      <div className="ml-[232px] min-h-screen">
        <header className="sticky top-0 z-10 flex h-[76px] items-center justify-between border-b border-line bg-ink/90 px-8 backdrop-blur-xl">
          <div className="flex items-center gap-3">
            <span className="font-mono text-[11px] text-slate-600">rudis</span>
            <span className="text-slate-700">/</span>
            <h1 className="text-[14px] font-medium text-slate-200">{t(pageTitleKeys[page])}</h1>
          </div>
          <div className="flex items-center gap-5">
            <button
              onClick={toggleLanguage}
              title={language === 'zh-CN' ? t('language.switchToEnglish') : t('language.switchToChinese')}
              aria-label={language === 'zh-CN' ? t('language.switchToEnglish') : t('language.switchToChinese')}
              className="inline-flex items-center gap-1.5 rounded-md border border-line bg-white/[0.025] px-2.5 py-1.5 font-mono text-[10px] text-slate-400 transition hover:border-slate-600 hover:text-white"
            >
              <Languages size={13} />
              {language === 'zh-CN' ? t('language.english') : t('language.chinese')}
            </button>
            <div className="hidden items-center gap-2 font-mono text-[11px] text-slate-500 sm:flex">
              <Activity size={14} className="text-accent" />
              <span>RESP2</span>
              <span className="text-slate-700">·</span>
              <span>{metrics?.shards.length ?? 64} {t('status.shards')}</span>
            </div>
            <div className="h-5 w-px bg-line" />
            <div className="flex items-center gap-2 font-mono text-[11px] text-slate-400">
              <span className={`h-1.5 w-1.5 rounded-full ${online ? 'bg-accent' : 'bg-rose-400'}`} />
              {online ? t('status.live') : t('status.offline')}
            </div>
          </div>
        </header>

        <main className="mx-auto max-w-[1480px] px-8 py-8">
          <Suspense fallback={<div className="h-64 animate-pulse rounded-xl border border-line bg-panel" />}>
            {page === 'overview' && <Overview metrics={metrics} history={history} />}
            {page === 'keys' && <KeyBrowser />}
            {page === 'console' && <ConsolePage />}
            {page === 'slowlog' && <SlowlogPage />}
          </Suspense>
        </main>
      </div>
    </div>
  )
}
