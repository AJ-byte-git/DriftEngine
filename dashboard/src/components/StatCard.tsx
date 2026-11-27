interface StatCardProps {
  label: string
  value: number
  /** Optional Tailwind colour class for non-zero values, e.g. 'text-amber-400' */
  alertColor?: string
}

export default function StatCard({ label, value, alertColor }: StatCardProps) {
  const valueColor =
    alertColor && value > 0 ? alertColor : 'text-[var(--c-text-primary)]'

  return (
    <div className="rounded-[10px] bg-[var(--c-bg-surface)] border border-[var(--c-border)] px-5 py-4">
      <p className="text-xs font-semibold uppercase tracking-widest text-[var(--c-text-secondary)]">{label}</p>
      <p className={`mt-2 text-4xl font-bold tabular-nums ${valueColor}`}>
        {value.toLocaleString()}
      </p>
    </div>
  )
}
