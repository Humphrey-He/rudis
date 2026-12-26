import { useCallback, useEffect, useState } from 'react'
import { ArrowDown, ChevronDown, ChevronRight, Code2, LoaderCircle, RefreshCw, Search, X } from 'lucide-react'
import { api, formatBytes, formatTtl, type KeyRecord, type KeySummary } from '../api'
import { EmptyState, PageHeading } from '../components'
import { useI18n } from '../i18n'

type KeyPage = { keys: KeySummary[]; next_cursor: string }
type KeyType = 'all' | 'string' | 'hash' | 'list' | 'set' | 'zset'

export default function KeyBrowser() {
  const { t } = useI18n()
  const [pattern, setPattern] = useState('*')
  const [type, setType] = useState<KeyType>('all')
  const [keys, setKeys] = useState<KeySummary[]>([])
  const [cursor, setCursor] = useState('0')
  const [selectedKey, setSelectedKey] = useState<string | null>(null)
  const [loading, setLoading] = useState(false)
  const [error, setError] = useState('')
  const [refreshKey, setRefreshKey] = useState(0)

  const loadPage = useCallback(async (nextCursor: string, append: boolean) => {
    setLoading(true)
    setError('')
    try {
      const query = new URLSearchParams({ cursor: nextCursor, pattern: pattern || '*', limit: '50' })
      if (type !== 'all') query.set('type', type)
      const page = await api<KeyPage>(`/api/keys?${query}`)
      setKeys((previous) => append ? [...previous, ...page.keys] : page.keys)
      setCursor(page.next_cursor)
    } catch (reason) {
      setError(reason instanceof Error ? reason.message : t('keys.loadError'))
    } finally {
      setLoading(false)
    }
  }, [pattern, type])

  useEffect(() => {
    void loadPage('0', false)
  }, [loadPage, refreshKey])

  const search = () => {
    setSelectedKey(null)
    void loadPage('0', false)
  }

  const openEditor = (key: string) => setSelectedKey(key)

  return (
    <>
      <PageHeading
        eyebrow={t('keys.eyebrow')}
        title={t('keys.title')}
        description={t('keys.description')}
        action={
          <button onClick={() => { setSelectedKey(null); setRefreshKey((value) => value + 1) }} className="button-secondary">
            <RefreshCw size={14} /> {t('keys.refresh')}
          </button>
        }
      />

      <section className="overflow-hidden rounded-xl border border-line bg-panel">
        <div className="flex flex-wrap items-center gap-3 border-b border-line p-4">
          <div className="relative min-w-[220px] flex-1">
            <Search size={15} className="absolute left-3 top-1/2 -translate-y-1/2 text-slate-600" />
            <input
              value={pattern}
              onChange={(event) => setPattern(event.target.value)}
              onKeyDown={(event) => { if (event.key === 'Enter') search() }}
              placeholder={t('keys.searchPlaceholder')}
              className="input-base w-full pl-9"
            />
          </div>
          <label className="relative">
            <select value={type} onChange={(event) => setType(event.target.value as KeyType)} className="input-base min-w-[142px] appearance-none pr-9">
              <option value="all">{t('keys.allTypes')}</option>
              <option value="string">{t('keys.string')}</option>
              <option value="hash">{t('keys.hash')}</option>
              <option value="list">{t('keys.list')}</option>
              <option value="set">{t('keys.set')}</option>
              <option value="zset">{t('keys.sortedSet')}</option>
            </select>
            <ChevronDown size={14} className="pointer-events-none absolute right-3 top-1/2 -translate-y-1/2 text-slate-500" />
          </label>
          <button onClick={search} className="button-primary"><Search size={14} /> {t('keys.search')}</button>
        </div>

        <div className="grid grid-cols-[minmax(180px,1fr)_110px_130px_110px_32px] gap-4 border-b border-line bg-white/[0.015] px-5 py-3 font-mono text-[10px] uppercase tracking-[0.12em] text-slate-600">
          <span>{t('keys.key')}</span><span>{t('keys.type')}</span><span>{t('keys.ttl')}</span><span>{t('keys.size')}</span><span />
        </div>

        {error && <div className="border-b border-rose-900/40 bg-rose-950/20 px-5 py-3 text-xs text-rose-300">{error}</div>}
        {keys.map((entry) => (
          <button
            key={entry.key}
            onClick={() => openEditor(entry.key)}
            className={`grid w-full grid-cols-[minmax(180px,1fr)_110px_130px_110px_32px] items-center gap-4 border-b border-line/70 px-5 py-3.5 text-left transition hover:bg-white/[0.025] ${selectedKey === entry.key ? 'bg-accent/[0.045]' : ''}`}
          >
            <span className="truncate font-mono text-[12px] text-slate-200">{entry.key}</span>
            <span><TypeBadge type={entry.type} /></span>
            <span className="font-mono text-[11px] text-slate-500">{formatTtl(entry.ttl_ms, t('keys.persistent'))}</span>
            <span className="font-mono text-[11px] text-slate-500">{formatBytes(entry.size_bytes)}</span>
            <ChevronRight size={15} className="text-slate-700" />
          </button>
        ))}

        {!loading && keys.length === 0 && cursor === '0' && !error && (
          <EmptyState icon={Search} title={t('keys.noKeys')} detail={t('keys.noKeysDetail')} />
        )}
        {!loading && keys.length === 0 && cursor !== '0' && <div className="px-5 py-4 text-center text-xs text-slate-600">{t('keys.noBatch')} · {t('keys.noBatchDetail')}</div>}
        {loading && <div className="flex h-24 items-center justify-center gap-2 text-xs text-slate-500"><LoaderCircle size={15} className="animate-spin" /> {t('keys.scanning')}</div>}
        {!loading && cursor !== '0' && (
          <div className="flex justify-center p-4">
            <button onClick={() => void loadPage(cursor, true)} className="button-secondary"><ArrowDown size={14} /> {keys.length > 0 ? t('keys.loadNext') : t('keys.continueScan')}</button>
          </div>
        )}
        {!loading && keys.length > 0 && cursor === '0' && <div className="px-5 py-3 text-center font-mono text-[10px] text-slate-700">{keys.length} {t('keys.endOfScan')}</div>}
      </section>

      {selectedKey && <KeyEditor keyName={selectedKey} onClose={() => setSelectedKey(null)} onSaved={() => { setSelectedKey(null); setRefreshKey((value) => value + 1) }} />}
    </>
  )
}

function TypeBadge({ type }: { type: KeySummary['type'] }) {
  const { t } = useI18n()
  const styles: Record<KeySummary['type'], string> = {
    string: 'border-sky-400/20 bg-sky-400/[0.07] text-sky-300',
    hash: 'border-violet-400/20 bg-violet-400/[0.07] text-violet-300',
    list: 'border-amber-400/20 bg-amber-400/[0.07] text-amber-300',
    set: 'border-accent/20 bg-accent/[0.07] text-accent',
    zset: 'border-cyan-400/20 bg-cyan-400/[0.07] text-cyan-300',
  }
  const labels: Record<KeySummary['type'], string> = {
    string: t('keys.string'),
    hash: t('keys.hash'),
    list: t('keys.list'),
    set: t('keys.set'),
    zset: t('keys.sortedSet'),
  }
  return <span className={`rounded border px-1.5 py-0.5 font-mono text-[10px] ${styles[type]}`}>{labels[type]}</span>
}

function KeyEditor({ keyName, onClose, onSaved }: { keyName: string; onClose: () => void; onSaved: () => void }) {
  const { t } = useI18n()
  const [record, setRecord] = useState<KeyRecord | null>(null)
  const [valueType, setValueType] = useState<KeyRecord['type']>('string')
  const [valueText, setValueText] = useState('')
  const [ttl, setTtl] = useState('')
  const [loading, setLoading] = useState(true)
  const [saving, setSaving] = useState(false)
  const [error, setError] = useState('')
  const readOnly = record?.type === 'zset'

  useEffect(() => {
    let active = true
    api<KeyRecord>(`/api/keys/${encodeURIComponent(keyName)}`)
      .then((next) => {
        if (!active) return
        setRecord(next)
        setValueType(next.type)
        setValueText(JSON.stringify(next.value, null, 2))
        setTtl(next.ttl_ms >= 0 ? String(next.ttl_ms) : '')
      })
      .catch((reason) => setError(reason instanceof Error ? reason.message : t('keys.loadError')))
      .finally(() => { if (active) setLoading(false) })
    return () => { active = false }
  }, [keyName])

  const save = async () => {
    setSaving(true)
    setError('')
    try {
      const value = JSON.parse(valueText) as KeyRecord['value']
      const saved = await api<KeyRecord>(`/api/keys/${encodeURIComponent(keyName)}`, {
        method: 'PUT',
        body: JSON.stringify({ type: valueType, value, ttl_ms: ttl === '' ? -1 : Number(ttl) }),
      })
      setRecord(saved)
      onSaved()
    } catch (reason) {
      setError(reason instanceof Error ? reason.message : t('keys.saveError'))
    } finally {
      setSaving(false)
    }
  }

  const remove = async () => {
    if (!window.confirm(t('keys.deleteConfirm', { key: keyName }))) return
    try {
      await api(`/api/keys/${encodeURIComponent(keyName)}`, { method: 'DELETE' })
      onSaved()
    } catch (reason) {
      setError(reason instanceof Error ? reason.message : t('keys.deleteError'))
    }
  }

  return (
    <div className="fixed inset-0 z-40 flex justify-end bg-black/55" onMouseDown={(event) => { if (event.target === event.currentTarget) onClose() }}>
      <aside className="flex h-full w-full max-w-[560px] flex-col border-l border-line bg-[#0d131b] shadow-2xl shadow-black/30">
        <div className="flex items-start justify-between border-b border-line px-6 py-5">
          <div className="min-w-0">
            <div className="mb-2 flex items-center gap-2 font-mono text-[10px] uppercase tracking-[0.16em] text-accent/75"><Code2 size={13} /> {readOnly ? t('keys.keyDetails') : t('keys.keyEditor')}</div>
            <div className="truncate font-mono text-[13px] text-white">{keyName}</div>
          </div>
          <button onClick={onClose} className="icon-button"><X size={16} /></button>
        </div>

        {loading ? (
          <div className="flex flex-1 items-center justify-center text-sm text-slate-500"><LoaderCircle size={16} className="mr-2 animate-spin" /> {t('keys.loading')}</div>
        ) : (
          <>
            <div className="grid grid-cols-2 gap-3 border-b border-line px-6 py-4">
              <div className="rounded-lg border border-line bg-white/[0.02] p-3"><div className="text-[10px] text-slate-600">{t('keys.type').toUpperCase()}</div><div className="mt-1 font-mono text-xs text-slate-200">{record?.type}</div></div>
              <div className="rounded-lg border border-line bg-white/[0.02] p-3"><div className="text-[10px] text-slate-600">{t('keys.size').toUpperCase()}</div><div className="mt-1 font-mono text-xs text-slate-200">{formatBytes(record?.size_bytes ?? 0)}</div></div>
            </div>
            <div className="flex-1 space-y-5 overflow-y-auto px-6 py-5">
              {!readOnly && <label className="block">
                <span className="field-label">{t('keys.dataType')}</span>
                <select value={valueType} onChange={(event) => setValueType(event.target.value as KeyRecord['type'])} className="input-base w-full">
                  <option value="string">{t('keys.string')}</option><option value="hash">{t('keys.hash')}</option><option value="list">{t('keys.list')}</option><option value="set">{t('keys.set')}</option>
                </select>
              </label>}
              <label className="block">
                <span className="field-label">{t('keys.value')} <span className="normal-case tracking-normal text-slate-700">{readOnly ? t('keys.readOnlyValue') : t('keys.json')}</span></span>
                <textarea value={valueText} readOnly={readOnly} onChange={(event) => setValueText(event.target.value)} spellCheck={false} className="input-base min-h-[280px] w-full resize-y font-mono text-[12px] leading-6 read-only:opacity-80" />
              </label>
              {readOnly ? <div className="max-w-[220px]">
                <span className="field-label">{t('keys.ttl')}</span>
                <div className="input-base font-mono text-slate-400">{formatTtl(record?.ttl_ms ?? -1, t('keys.persistent'))}</div>
              </div> : <label className="block max-w-[220px]">
                <span className="field-label">{t('keys.ttl')} <span className="normal-case tracking-normal text-slate-700">{t('keys.ttlMilliseconds')}</span></span>
                <input type="number" min="1" value={ttl} onChange={(event) => setTtl(event.target.value)} placeholder={t('keys.persistentPlaceholder')} className="input-base w-full font-mono" />
              </label>}
              {error && <div className="rounded-lg border border-rose-900/50 bg-rose-950/20 px-3 py-2 text-xs leading-5 text-rose-300">{error}</div>}
            </div>
            <div className="flex items-center justify-between border-t border-line px-6 py-4">
              <button onClick={remove} className="button-danger">{t('keys.delete')}</button>
              <div className="flex gap-2"><button onClick={onClose} className="button-secondary">{t('keys.close')}</button>{!readOnly && <button disabled={saving} onClick={save} className="button-primary">{saving && <LoaderCircle size={14} className="animate-spin" />} {t('keys.save')}</button>}</div>
            </div>
          </>
        )}
      </aside>
    </div>
  )
}
