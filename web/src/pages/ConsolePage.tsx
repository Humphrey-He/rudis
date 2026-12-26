import { useEffect, useRef, useState, type KeyboardEvent } from 'react'
import { ArrowDownToLine, CircleHelp, CornerDownLeft, LoaderCircle, Play, Trash2 } from 'lucide-react'
import { api } from '../api'
import { EmptyState, PageHeading } from '../components'
import { useI18n } from '../i18n'

type ConsoleResult = { result: string; duration_micros: number; ok: boolean }
type ConsoleEntry = ConsoleResult & { command: string; time: string }

const suggestions = ['PING', 'GET key', 'SET key value', 'TTL key', 'LRANGE key 0 -1']

export default function ConsolePage() {
  const { language, t } = useI18n()
  const [command, setCommand] = useState('')
  const [history, setHistory] = useState<ConsoleEntry[]>([])
  const [commandHistory, setCommandHistory] = useState<string[]>([])
  const [historyIndex, setHistoryIndex] = useState(-1)
  const [running, setRunning] = useState(false)
  const [error, setError] = useState('')
  const input = useRef<HTMLInputElement>(null)
  const output = useRef<HTMLDivElement>(null)

  useEffect(() => {
    output.current?.scrollTo({ top: output.current.scrollHeight, behavior: 'smooth' })
  }, [history])

  const execute = async (value = command) => {
    const trimmed = value.trim()
    if (!trimmed || running) return
    setRunning(true)
    setError('')
    setCommand('')
    setHistoryIndex(-1)
    setCommandHistory((previous) => [...previous, trimmed])
    try {
      const result = await api<ConsoleResult>('/api/exec', { method: 'POST', body: JSON.stringify({ command: trimmed }) })
      setHistory((previous) => [...previous, { ...result, command: trimmed, time: new Date().toLocaleTimeString(language) }])
    } catch (reason) {
      setError(reason instanceof Error ? reason.message : t('console.requestFailed'))
    } finally {
      setRunning(false)
      input.current?.focus()
    }
  }

  const handleKeyDown = (event: KeyboardEvent<HTMLInputElement>) => {
    if (event.key === 'Enter') {
      event.preventDefault()
      void execute()
    } else if (event.key === 'ArrowUp') {
      event.preventDefault()
      const next = Math.max(0, historyIndex < 0 ? commandHistory.length - 1 : historyIndex - 1)
      setHistoryIndex(next)
      setCommand(commandHistory[next] ?? '')
    } else if (event.key === 'ArrowDown') {
      event.preventDefault()
      const next = Math.min(commandHistory.length, historyIndex + 1)
      setHistoryIndex(next === commandHistory.length ? -1 : next)
      setCommand(commandHistory[next] ?? '')
    }
  }

  return (
    <>
      <PageHeading eyebrow={t('console.eyebrow')} title={t('console.title')} description={t('console.description')} />
      <section className="overflow-hidden rounded-xl border border-line bg-[#0b1118]">
        <div className="flex h-11 items-center justify-between border-b border-line px-4">
          <div className="flex items-center gap-2 font-mono text-[10px] text-slate-600"><span className="h-2 w-2 rounded-full bg-rose-400/70" /><span className="h-2 w-2 rounded-full bg-amber-300/70" /><span className="h-2 w-2 rounded-full bg-accent/80" /><span className="ml-2">rudis-cli</span></div>
          <button onClick={() => setHistory([])} className="inline-flex items-center gap-1.5 text-[10px] text-slate-600 transition hover:text-slate-300"><Trash2 size={12} /> {t('console.clear')}</button>
        </div>

        <div ref={output} className="min-h-[400px] max-h-[calc(100vh-360px)] overflow-y-auto px-5 py-5">
          {history.length === 0 ? (
            <EmptyState icon={CircleHelp} title={t('console.ready')} detail={t('console.readyDetail')} />
          ) : (
            <div className="space-y-5">
              {history.map((entry, index) => (
                <div key={`${entry.time}-${index}`}>
                  <div className="flex items-baseline gap-2 font-mono text-[12px]">
                    <span className="text-accent">rudis&gt;</span><span className="text-slate-200">{entry.command}</span>
                    <span className="ml-auto text-[10px] text-slate-700">{entry.time}</span>
                  </div>
                  <pre className={`mt-2 whitespace-pre-wrap break-words border-l pl-3 font-mono text-[12px] leading-6 ${entry.ok ? 'border-line text-slate-400' : 'border-rose-500/50 text-rose-300'}`}>{entry.result || `(${t('console.emptyResult')})`}</pre>
                  <div className="mt-1 pl-3 font-mono text-[10px] text-slate-700">{entry.duration_micros.toLocaleString()} μs</div>
                </div>
              ))}
            </div>
          )}
        </div>

        {error && <div className="border-t border-rose-900/40 bg-rose-950/20 px-5 py-2.5 text-xs text-rose-300">{error}</div>}
        <div className="border-t border-line bg-white/[0.015] p-4">
          <div className="flex items-center gap-3 rounded-lg border border-line bg-[#080c11] px-4 py-3 focus-within:border-accent/40">
            <span className="font-mono text-[12px] text-accent">&gt;</span>
            <input ref={input} value={command} onChange={(event) => setCommand(event.target.value)} onKeyDown={handleKeyDown} disabled={running} placeholder={t('console.placeholder')} className="min-w-0 flex-1 bg-transparent font-mono text-[12px] text-slate-200 outline-none placeholder:text-slate-700" />
            <span className="hidden items-center gap-1.5 font-mono text-[9px] text-slate-700 sm:flex"><CornerDownLeft size={11} /> ENTER</span>
            <button onClick={() => void execute()} disabled={running || !command.trim()} className="grid h-8 w-8 place-items-center rounded-md bg-accent text-[#06130e] transition hover:bg-emerald-300 disabled:cursor-not-allowed disabled:opacity-30">
              {running ? <LoaderCircle size={15} className="animate-spin" /> : <Play size={14} fill="currentColor" />}
            </button>
          </div>
          <div className="mt-3 flex flex-wrap items-center gap-2">
            <span className="mr-1 text-[10px] text-slate-700">{t('console.try')}</span>
            {suggestions.map((item) => <button key={item} onClick={() => { setCommand(item); input.current?.focus() }} className="rounded border border-line px-2 py-1 font-mono text-[10px] text-slate-500 transition hover:border-slate-600 hover:text-slate-300">{item}</button>)}
            {running && <span className="ml-auto inline-flex items-center gap-1.5 text-[10px] text-slate-600"><ArrowDownToLine size={12} /> {t('console.executing')}</span>}
          </div>
        </div>
      </section>
    </>
  )
}
