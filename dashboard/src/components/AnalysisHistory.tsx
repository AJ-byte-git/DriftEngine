import AnalysisCard from './AnalysisCard'
import type { AnalysisFull, AnalysisSummary } from '../types'

interface AnalysisHistoryProps {
  analyses: AnalysisSummary[]
  /** Freshly created analysis that should auto-expand at top */
  newResult?: AnalysisFull | null
}

export default function AnalysisHistory({ analyses, newResult }: AnalysisHistoryProps) {
  if (analyses.length === 0 && !newResult) {
    return (
      <p className="text-sm text-gray-600 py-4">
        No analyses run yet. Select databases above and click Run Analysis.
      </p>
    )
  }

  // Deduplicate: if newResult is in the fetched list already, don't double-render it
  const filteredAnalyses = newResult
    ? analyses.filter((a) => a.id !== newResult.id)
    : analyses

  return (
    <div className="space-y-3">
      {/* Freshly created result — auto-expanded at top */}
      {newResult && (
        <AnalysisCard
          key={`new-${newResult.id}`}
          analysis={newResult}
          initialFull={newResult}
        />
      )}

      {filteredAnalyses.map((a) => (
        <AnalysisCard key={a.id} analysis={a} />
      ))}
    </div>
  )
}
