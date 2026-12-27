interface SampleDataViewProps {
  rows: Record<string, unknown>[]
}

export default function SampleDataView({ rows }: SampleDataViewProps) {
  if (rows.length === 0) {
    return (
      <p className="text-sm text-gray-600 py-2">No data yet</p>
    )
  }

  const columns = Object.keys(rows[0])

  return (
    <div className="overflow-x-auto rounded-lg border border-gray-800">
      <table className="min-w-full text-sm">
        <thead>
          <tr className="bg-[color-mix(in_srgb,var(--c-bg-elevated)_60%,transparent)] text-left text-xs uppercase tracking-widest text-gray-500">
            {columns.map((col) => (
              <th key={col} className="px-4 py-2.5 whitespace-nowrap">
                {col}
              </th>
            ))}
          </tr>
        </thead>
        <tbody className="divide-y divide-gray-800">
          {rows.map((row, i) => (
            <tr key={i} className="hover:bg-[color-mix(in_srgb,var(--c-bg-elevated)_30%,transparent)] transition-colors">
              {columns.map((col) => (
                <td key={col} className="px-4 py-2.5 font-mono text-xs text-gray-300 max-w-xs truncate">
                  {row[col] === null || row[col] === undefined ? (
                    <span className="text-gray-500 italic">null</span>
                  ) : (
                    String(row[col])
                  )}
                </td>
              ))}
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  )
}
