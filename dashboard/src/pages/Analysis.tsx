import { useQuery, useQueryClient } from '@tanstack/react-query'
import { Sparkles } from 'lucide-react'
import toast from 'react-hot-toast'
import { useState } from 'react'
import { api } from '../api/client'
import AnalysisHistory from '../components/AnalysisHistory'
import { SkeletonAnalysisCard } from '../components/Skeleton'
import type { AnalysisFull } from '../types'

export default function Analysis() {
  const queryClient = useQueryClient()

  const [selectedDbs, setSelectedDbs] = useState<string[]>([])
  const [selectedTables, setSelectedTables] = useState<string[]>([])
  const [running, setRunning] = useState(false)
  const [runError, setRunError] = useState<string | null>(null)
  const [newResult, setNewResult] = useState<AnalysisFull | null>(null)

  // Database list
  const { data: dbList } = useQuery({
    queryKey: ['databases'],
    queryFn: api.databases,
    staleTime: Infinity,
  })

  // Tables for all selected databases (union)
  const tableQueries = useQuery({
    queryKey: ['tables-multi', selectedDbs],
    queryFn: async () => {
      const results = await Promise.all(selectedDbs.map((db) => api.tables(db)))
      const union = Array.from(new Set(results.flatMap((r) => r.tables))).sort()
      return union
    },
    enabled: selectedDbs.length > 0,
    staleTime: Infinity,
  })

  // History — loaded on page load, not auto-refreshed
  const { data: historyData, isLoading: historyLoading } = useQuery({
    queryKey: ['analysis-history'],
    queryFn: api.analysisHistory,
    staleTime: Infinity,
  })

  function toggleDb(db: string) {
    setSelectedDbs((prev) =>
      prev.includes(db) ? prev.filter((d) => d !== db) : [...prev, db],
    )
    // Reset table selection when databases change
    setSelectedTables([])
  }

  function toggleTable(table: string) {
    setSelectedTables((prev) =>
      prev.includes(table) ? prev.filter((t) => t !== table) : [...prev, table],
    )
  }

  async function handleRunAnalysis() {
    if (selectedDbs.length === 0) return
    setRunning(true)
    setRunError(null)
    setNewResult(null)
    try {
      const result = await api.runAnalysis({
        databases_in_context: selectedDbs,
        tables_in_context: selectedTables,
      })
      setNewResult(result)
      await queryClient.invalidateQueries({ queryKey: ['analysis-history'] })
      toast.success('Analysis complete')
    } catch (err: unknown) {
      const msg = err instanceof Error ? err.message : 'Analysis failed.'
      setRunError(msg)
      toast.error(`Analysis failed — ${msg}`)
    } finally {
      setRunning(false)
    }
  }

  const availableTables = tableQueries.data ?? []

  return (
    <div className="px-8 py-6 space-y-8 max-w-4xl">
      <h1 className="text-2xl font-bold text-white">Analysis</h1>

      {/* ── Trigger panel ─────────────────────────────────────────────────── */}
      <section className="rounded-[10px] bg-[var(--c-bg-surface)] border border-[var(--c-border)] px-6 py-5 space-y-5">
        <h2 className="text-sm font-semibold text-gray-300">Run Analysis</h2>

        <div className="grid grid-cols-1 sm:grid-cols-2 gap-5">
          {/* Databases multi-select */}
          <div>
            <label className="block text-xs font-semibold uppercase tracking-widest text-gray-500 mb-2">
              Databases in context
            </label>
            {!dbList ? (
              <p className="text-xs text-gray-600">Loading…</p>
            ) : (
              <div className="space-y-1 max-h-40 overflow-y-auto">
                {dbList.databases.map((db) => (
                  <label
                    key={db}
                    className="flex items-center gap-2.5 cursor-pointer rounded-md px-2 py-1.5
                               hover:bg-[var(--c-bg-elevated)] transition-colors"
                  >
                    <input
                      type="checkbox"
                      checked={selectedDbs.includes(db)}
                      onChange={() => toggleDb(db)}
                      className="accent-indigo-500 h-3.5 w-3.5 cursor-pointer"
                    />
                    <span className="text-sm text-gray-300 font-mono">{db}</span>
                  </label>
                ))}
              </div>
            )}
          </div>

          {/* Tables multi-select */}
          <div>
            <label className="block text-xs font-semibold uppercase tracking-widest text-gray-500 mb-2">
              Tables in context
            </label>
            {selectedDbs.length === 0 ? (
              <p className="text-xs text-gray-600">Select a database first.</p>
            ) : tableQueries.isLoading ? (
              <p className="text-xs text-gray-600">Loading tables…</p>
            ) : availableTables.length === 0 ? (
              <p className="text-xs text-gray-600">No user tables found.</p>
            ) : (
              <div className="space-y-1 max-h-40 overflow-y-auto">
                {availableTables.map((table) => (
                  <label
                    key={table}
                    className="flex items-center gap-2.5 cursor-pointer rounded-md px-2 py-1.5
                               hover:bg-[var(--c-bg-elevated)] transition-colors"
                  >
                    <input
                      type="checkbox"
                      checked={selectedTables.includes(table)}
                      onChange={() => toggleTable(table)}
                      className="accent-indigo-500 h-3.5 w-3.5 cursor-pointer"
                    />
                    <span className="text-sm text-gray-300 font-mono">{table}</span>
                  </label>
                ))}
              </div>
            )}
          </div>
        </div>

        {/* Run button */}
        <div className="flex items-center gap-4">
          <button
            onClick={() => void handleRunAnalysis()}
            disabled={selectedDbs.length === 0 || running}
            className="flex items-center gap-2 rounded-lg bg-[var(--c-accent)] px-5 py-2.5 text-sm
                       font-semibold text-white hover:bg-[var(--c-accent-hover)] transition-colors
                       disabled:opacity-40 disabled:cursor-not-allowed"
          >
            {running ? (
                <span className="h-4 w-4 rounded-full border-2 border-white/30 border-t-white animate-spin" />
              ) : (
                <Sparkles size={14} />
              )}
              {running ? 'Analysing… (may take 5–15s)' : 'Run Analysis'}
          </button>

          {runError && (
            <p className="text-sm text-red-400">{runError}</p>
          )}
        </div>
      </section>

      {/* ── History list ──────────────────────────────────────────────────── */}
      <section>
        <h2 className="mb-4 text-xs font-semibold uppercase tracking-widest text-gray-500">
          Analysis History
        </h2>

        {historyLoading ? (
          <div className="space-y-3">
            {Array.from({ length: 3 }).map((_, i) => <SkeletonAnalysisCard key={i} />)}
          </div>
        ) : (
          <AnalysisHistory
            analyses={historyData?.analyses ?? []}
            newResult={newResult}
          />
        )}
      </section>
    </div>
  )
}
