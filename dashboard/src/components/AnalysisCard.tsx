import { useState } from 'react'
import { ChevronDown, ChevronUp } from 'lucide-react'
import ReactMarkdown from 'react-markdown'
import { api } from '../api/client'
import type { AnalysisFull, AnalysisSummary } from '../types'

interface AnalysisCardProps {
  analysis: AnalysisSummary
  /** If already expanded (e.g. freshly created), pass the full data directly */
  initialFull?: AnalysisFull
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

export default function AnalysisCard({ analysis, initialFull }: AnalysisCardProps) {
  const [expanded, setExpanded] = useState(!!initialFull)
  const [full, setFull] = useState<AnalysisFull | null>(initialFull ?? null)
  const [loading, setLoading] = useState(false)
  const [error, setError] = useState<string | null>(null)

  async function handleExpand() {
    if (expanded) {
      setExpanded(false)
      return
    }
    if (full) {
      setExpanded(true)
      return
    }
    setLoading(true)
    setError(null)
    try {
      const data = await api.analysisById(analysis.id)
      setFull(data)
      setExpanded(true)
    } catch (err: unknown) {
      setError(err instanceof Error ? err.message : 'Failed to load analysis.')
    } finally {
      setLoading(false)
    }
  }

  return (
    <div className="rounded-[10px] bg-[var(--c-bg-surface)] border border-[var(--c-border)] overflow-hidden">
      {/* Card header */}
      <div className="px-5 py-4 space-y-3">
        {/* Meta row */}
        <div className="flex flex-wrap items-center gap-3">
          <span
            className="text-xs text-gray-400 cursor-default"
            title={new Date(analysis.triggered_at).toLocaleString()}
          >
            {relativeTime(analysis.triggered_at)}
          </span>

          {/* Database tags */}
          {analysis.databases_in_context.map((db) => (
            <span
              key={db}
              className="rounded-full bg-indigo-900/40 border border-indigo-800 px-2 py-0.5 text-xs text-indigo-300"
            >
              {db}
            </span>
          ))}

          {/* Table count */}
          <span className="text-xs text-gray-500 flex-shrink-0">
            {analysis.tables_in_context.length}{' '}
            {analysis.tables_in_context.length === 1 ? 'table' : 'tables'}
          </span>

          {/* Expand toggle */}
          <button
            onClick={() => void handleExpand()}
            disabled={loading}
            aria-expanded={expanded}
            className="ml-auto flex items-center gap-1 text-xs text-indigo-400 hover:text-indigo-300 transition-colors
                       disabled:opacity-50"
          >
            {loading ? 'Loading…' : expanded
              ? <><ChevronUp size={13} /> Collapse</>
              : <><ChevronDown size={13} /> Expand</>
            }
          </button>
        </div>

        {/* Summary line */}
        <p className="text-sm text-gray-300">{analysis.summary}</p>

        {error && (
          <p className="text-xs text-red-400">{error}</p>
        )}
      </div>

      {/* Expanded full response */}
      {expanded && full && (
        <div className="border-t border-gray-800 px-5 py-5">
          <div className="markdown-body">
            <ReactMarkdown>{full.full_response}</ReactMarkdown>
          </div>
        </div>
      )}
    </div>
  )
}
