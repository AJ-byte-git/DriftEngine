import CopyButton from './CopyButton'
import type { MigrationEntry } from '../types'

interface MigrationTimelineProps {
  history: MigrationEntry[]
}

const DRIFT_TYPE_STYLES: Record<string, { badge: string; dot: string }> = {
  ADDITIVE_SCALAR:  { badge: 'bg-green-900/50 text-green-400 border-green-800',   dot: 'bg-green-500' },
  TYPE_WIDENING:    { badge: 'bg-blue-900/50 text-blue-400 border-blue-800',      dot: 'bg-blue-500' },
  LLM_GENERATED:   { badge: 'bg-purple-900/50 text-purple-400 border-purple-800', dot: 'bg-purple-500' },
  JSONB_FALLBACK:  { badge: 'bg-teal-900/50 text-teal-400 border-teal-800',      dot: 'bg-teal-500' },
  PENDING_REVIEW:  { badge: 'bg-amber-900/50 text-amber-400 border-amber-800',   dot: 'bg-amber-500' },
}

const STATUS_STYLES: Record<string, string> = {
  APPLIED:        'bg-green-900/50 text-green-400',
  PENDING_REVIEW: 'bg-amber-900/50 text-amber-400',
  ROLLED_BACK:    'bg-red-900/50 text-red-400',
}

function getDriftStyle(driftType: string) {
  return DRIFT_TYPE_STYLES[driftType] ?? { badge: 'bg-gray-800 text-gray-400 border-gray-700', dot: 'bg-gray-600' }
}

function statusBadgeClass(s: string): string {
  return STATUS_STYLES[s] ?? 'bg-gray-800 text-gray-400'
}

function relativeTime(iso: string): string {
  const diff = Date.now() - new Date(iso).getTime()
  const s = Math.floor(diff / 1000)
  if (s < 60) return `${s}s ago`
  const m = Math.floor(s / 60)
  if (m < 60) return `${m}m ago`
  const h = Math.floor(m / 60)
  if (h < 24) return `${h}h ago`
  return `${Math.floor(h / 24)}d ago`
}

export default function MigrationTimeline({ history }: MigrationTimelineProps) {
  if (history.length === 0) {
    return (
      <p className="text-sm text-gray-600 py-4">
        No migrations recorded for this table.
      </p>
    )
  }

  return (
    <ol className="relative">
      {history.map((entry, idx) => {
        const { badge, dot } = getDriftStyle(entry.drift_type)
        const isLast = idx === history.length - 1

        return (
          <li key={entry.id} className="flex gap-4">
            {/* ── Connector column ── */}
            <div className="flex flex-col items-center flex-shrink-0 w-6">
              {/* Dot */}
              <div className={`mt-5 h-3 w-3 rounded-full flex-shrink-0 ring-2 ring-canvas-base ${dot}`} />
              {/* Vertical line — hidden on last item */}
              {!isLast && (
                <div className="flex-1 w-px bg-[var(--c-border)] mt-1 mb-0" />
              )}
            </div>

            {/* ── Card ── */}
            <div className={`flex-1 rounded-[10px] bg-[var(--c-bg-surface)] border border-[var(--c-border)] px-5 py-4 ${isLast ? '' : 'mb-4'}`}>
              {/* Top row */}
              <div className="flex flex-wrap items-center gap-2 mb-3">
                <span
                  className="text-xs text-gray-500 cursor-default"
                  title={new Date(entry.applied_at).toLocaleString()}
                >
                  {relativeTime(entry.applied_at)}
                </span>
                <span className="text-gray-500 text-xs">·</span>
                <span className="text-xs text-gray-600">
                  {new Date(entry.applied_at).toLocaleDateString(undefined, {
                    month: 'short', day: 'numeric', year: 'numeric',
                  })}
                </span>

                <span className={`rounded-full border px-2 py-0.5 text-xs font-medium ${badge}`}>
                  {entry.drift_type}
                </span>

                {entry.llm_generated && (
                  <span className="rounded-full px-2 py-0.5 text-xs font-medium bg-purple-900/40 text-purple-300 border border-purple-800">
                    LLM
                  </span>
                )}

                <span className={`ml-auto rounded-full px-2 py-0.5 text-xs font-medium ${statusBadgeClass(entry.status)}`}>
                  {entry.status}
                </span>
              </div>

              {/* DDL statement */}
              <div className="relative group">
                <pre className="rounded-md bg-gray-950 border border-gray-800 px-4 py-3 pr-20
                                text-xs font-mono text-green-300 overflow-x-auto whitespace-pre-wrap">
                  {entry.ddl_statement}
                </pre>
                <div className="absolute top-2 right-2 opacity-0 group-hover:opacity-100 focus-within:opacity-100 transition-opacity">
                  <CopyButton text={entry.ddl_statement} />
                </div>
              </div>

              {/* Semantic note */}
              {entry.semantic_note && (
                <p className="mt-2 text-xs text-gray-500 italic">
                  {entry.semantic_note}
                </p>
              )}

              {/* Reviewed by */}
              {entry.reviewed_by && (
                <p className="mt-1 text-xs text-gray-600">
                  Reviewed by: {entry.reviewed_by}
                </p>
              )}
            </div>
          </li>
        )
      })}
    </ol>
  )
}
