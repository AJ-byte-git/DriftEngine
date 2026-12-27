interface DatabaseDropdownProps {
  databases: string[]
  selected: string
  onChange: (db: string) => void
  loading?: boolean
}

export default function DatabaseDropdown({
  databases,
  selected,
  onChange,
  loading = false,
}: DatabaseDropdownProps) {
  return (
    <div>
      <label htmlFor="explorer-database" className="block text-xs font-semibold uppercase tracking-widest text-gray-500 mb-1.5">
        Database
      </label>
      <select
        id="explorer-database"
        value={selected}
        onChange={(e) => onChange(e.target.value)}
        disabled={loading}
        className="w-full rounded-md bg-gray-800 border border-gray-700 px-3 py-2 text-sm
                   text-gray-100 focus:outline-none focus:ring-2 focus:ring-indigo-500
                   disabled:opacity-50"
      >
        <option value="">Select database…</option>
        {databases.map((db) => (
          <option key={db} value={db}>
            {db}
          </option>
        ))}
      </select>
    </div>
  )
}
