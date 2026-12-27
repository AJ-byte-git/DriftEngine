import type { Column } from '../types'

interface SchemaViewProps {
  table: string
  columns: Column[]
  rowCount: number
}

// ── Type badge colour mapping ─────────────────────────────────────────────────

function getTypeBadgeClass(pgType: string): string {
  const t = pgType.toLowerCase()

  if (t.includes('bigint') || t.includes('smallint') || t.includes('integer') || t.includes('serial'))
    return 'bg-blue-900/50 text-blue-300 border-blue-800'

  if (t.includes('numeric') || t.includes('decimal') || t.includes('real') || t.includes('double') || t.includes('float'))
    return 'bg-cyan-900/50 text-cyan-300 border-cyan-800'

  if (t.includes('timestamptz') || t.includes('timestamp') || t.includes('timetz') || t.includes('time') || t.includes('date') || t.includes('interval'))
    return 'bg-violet-900/50 text-violet-300 border-violet-800'

  if (t.includes('boolean'))
    return 'bg-amber-900/50 text-amber-300 border-amber-800'

  if (t.includes('jsonb') || t.includes('json'))
    return 'bg-orange-900/50 text-orange-300 border-orange-800'

  if (t.includes('uuid'))
    return 'bg-pink-900/50 text-pink-300 border-pink-800'

  if (t.includes('text') || t.includes('varchar') || t.includes('character') || t.includes('char'))
    return 'bg-green-900/50 text-green-300 border-green-800'

  if (t.includes('bytea'))
    return 'bg-red-900/50 text-red-300 border-red-800'

  // fallback
  return 'bg-gray-800 text-gray-400 border-gray-700'
}

// Shorten verbose PG type names for display
function shortType(pgType: string): string {
  return pgType
    .replace('timestamp with time zone', 'timestamptz')
    .replace('timestamp without time zone', 'timestamp')
    .replace('time with time zone', 'timetz')
    .replace('double precision', 'float8')
    .replace('character varying', 'varchar')
    .replace('character', 'char')
}

export default function SchemaView({ table, columns, rowCount }: SchemaViewProps) {
  return (
    <div className="space-y-4">
      {/* Heading with row count */}
      <div className="flex items-baseline gap-3">
        <h2 className="text-lg font-semibold text-white">{table}</h2>
        <span className="text-sm text-gray-500">
          {rowCount.toLocaleString()} {rowCount === 1 ? 'row' : 'rows'}
        </span>
      </div>

      {/* Column table */}
      <div className="overflow-x-auto rounded-lg border border-gray-800">
        <table className="min-w-full text-sm">
          <thead>
            <tr className="bg-[color-mix(in_srgb,var(--c-bg-elevated)_60%,transparent)] text-left text-xs uppercase tracking-widest text-gray-500">
              <th className="px-4 py-2.5">#</th>
              <th className="px-4 py-2.5">Column</th>
              <th className="px-4 py-2.5">Type</th>
              <th className="px-4 py-2.5">Nullable</th>
              <th className="px-4 py-2.5">Default</th>
            </tr>
          </thead>
          <tbody className="divide-y divide-gray-800">
            {columns.map((col, idx) => (
              <tr key={col.name} className="hover:bg-[color-mix(in_srgb,var(--c-bg-elevated)_30%,transparent)] transition-colors">
                {/* Ordinal */}
                <td className="px-4 py-2.5 text-xs text-gray-400 tabular-nums">
                  {idx + 1}
                </td>
                {/* Column name */}
                <td className="px-4 py-2.5 font-mono text-gray-100 font-medium">
                  {col.name}
                </td>
                {/* Type badge */}
                <td className="px-4 py-2.5">
                  <span
                    className={`inline-block rounded border px-2 py-0.5 font-mono text-xs ${getTypeBadgeClass(col.type)}`}
                  >
                    {shortType(col.type)}
                  </span>
                </td>
                {/* Nullable */}
                <td className="px-4 py-2.5">
                  {col.nullable ? (
                    <span className="text-xs text-gray-400">null</span>
                  ) : (
                    <span className="text-xs font-medium text-gray-200">not null</span>
                  )}
                </td>
                {/* Default */}
                <td className="px-4 py-2.5 font-mono text-xs text-gray-500 max-w-xs truncate">
                  {col.default ?? <span className="text-gray-700">—</span>}
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </div>
  )
}
