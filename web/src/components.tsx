import type { ReactNode } from 'react'
import type { LucideIcon } from 'lucide-react'

export function PageHeading({ eyebrow, title, description, action }: {
  eyebrow: string
  title: string
  description: string
  action?: ReactNode
}) {
  return (
    <div className="mb-7 flex flex-wrap items-end justify-between gap-4">
      <div>
        <div className="mb-2 font-mono text-[10px] uppercase tracking-[0.2em] text-accent/75">{eyebrow}</div>
        <h2 className="text-[25px] font-semibold tracking-[-0.03em] text-white">{title}</h2>
        <p className="mt-1.5 text-[13px] text-slate-500">{description}</p>
      </div>
      {action}
    </div>
  )
}

export function EmptyState({ icon: Icon, title, detail }: {
  icon: LucideIcon
  title: string
  detail: string
}) {
  return (
    <div className="flex min-h-[280px] flex-col items-center justify-center text-center">
      <div className="mb-4 grid h-12 w-12 place-items-center rounded-2xl border border-line bg-white/[0.02] text-slate-500">
        <Icon size={20} strokeWidth={1.6} />
      </div>
      <div className="text-sm font-medium text-slate-300">{title}</div>
      <div className="mt-1.5 max-w-sm text-xs leading-5 text-slate-600">{detail}</div>
    </div>
  )
}
