interface TableSelectorProps {
  tables: string[]
  selected: string
  onChange: (table: string) => void
  loading?: boolean
}

export default function TableSelector({
  tables,
  selected,
  onChange,
  loading = false,
}: TableSelectorProps) {
  if (loading) {
    return (
      <div>
        <label className="block text-xs font-semibold uppercase tracking-widest text-gray-500 mb-1.5">
          Tables
        </label>
        <p className="text-xs text-gray-600 py-2">Loading tables…</p>
      </div>
    )
  }

  if (tables.length === 0) {
    return (
      <div>
        <label className="block text-xs font-semibold uppercase tracking-widest text-gray-500 mb-1.5">
          Tables
        </label>
        <p className="text-xs text-gray-600 py-2">No user tables found.</p>
      </div>
    )
  }

  return (
    <div>
      <label className="block text-xs font-semibold uppercase tracking-widest text-gray-500 mb-1.5">
        Tables
      </label>
      <ul className="space-y-0.5 max-h-80 overflow-y-auto">
        {tables.map((t) => (
          <li key={t}>
            <button
              onClick={() => onChange(t)}
              aria-pressed={selected === t}
              className={[
                'w-full rounded-md px-3 py-1.5 text-left text-sm transition-colors',
                selected === t
                  ? 'bg-indigo-600 text-white font-medium'
                  : 'text-gray-400 hover:bg-[var(--c-bg-elevated)] hover:text-gray-100',
              ].join(' ')}
            >
              {t}
            </button>
          </li>
        ))}
      </ul>
    </div>
  )
}
