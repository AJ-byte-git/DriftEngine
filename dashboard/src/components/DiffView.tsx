import CopyButton from './CopyButton'
import type { MigrationEntry } from '../types'

interface DiffViewProps {
  entries: MigrationEntry[]
  /** ISO timestamp of when the payload was sent — used to filter entries */
  sentAt: string
}

export default function DiffView({ entries, sentAt }: DiffViewProps) {
  // Only show entries applied after the payload was sent
  const newEntries = entries.filter(
    (e) => new Date(e.applied_at).getTime() >= new Date(sentAt).getTime() - 2000,
  )

  if (newEntries.length === 0) {
    return (
      <p className="text-sm text-gray-500 italic">
        No schema changes — direct insert
      </p>
    )
  }

  return (
    <div className="space-y-2">
      {newEntries.map((entry) => (
        <div key={entry.id} className="flex items-start gap-2">
          <span className="mt-0.5 text-green-400 font-bold text-sm select-none">+</span>
          <div className="relative group flex-1">
            <pre className="rounded-md bg-gray-950 border border-green-900/40 px-3 py-2 pr-16
                            text-xs font-mono text-green-300 overflow-x-auto whitespace-pre-wrap">
              {entry.ddl_statement}
            </pre>
            <div className="absolute top-1.5 right-1.5 opacity-0 group-hover:opacity-100 focus-within:opacity-100 transition-opacity">
              <CopyButton text={entry.ddl_statement} />
            </div>
          </div>
        </div>
      ))}
    </div>
  )
}
