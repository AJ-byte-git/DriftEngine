/**
 * Skeleton — shimmer placeholder for loading states.
 *
 * Usage:
 *   <Skeleton className="h-8 w-48" />           single bar
 *   <SkeletonCard />                             stat card shape
 *   <SkeletonTable rows={4} cols={4} />          table shape
 *   <SkeletonTimeline entries={3} />             timeline shape
 */

interface SkeletonProps {
  className?: string
}

export function Skeleton({ className = '' }: SkeletonProps) {
  return (
    <div
      className={`animate-pulse rounded-md bg-gray-800 ${className}`}
    />
  )
}

// ── Stat card shape ───────────────────────────────────────────────────────────
export function SkeletonCard() {
  return (
    <div className="rounded-[10px] bg-[var(--c-bg-surface)] border border-[var(--c-border)] px-5 py-4 space-y-3">
      <Skeleton className="h-3 w-24" />
      <Skeleton className="h-8 w-16" />
    </div>
  )
}

// ── Table shape ───────────────────────────────────────────────────────────────
interface SkeletonTableProps {
  rows?: number
  cols?: number
}

export function SkeletonTable({ rows = 4, cols = 4 }: SkeletonTableProps) {
  return (
    <div className="rounded-lg border border-gray-800 overflow-hidden">
      {/* Header row */}
      <div className="bg-[color-mix(in_srgb,var(--c-bg-elevated)_60%,transparent)] px-4 py-2.5 flex gap-6">
        {Array.from({ length: cols }).map((_, i) => (
          <Skeleton key={i} className="h-2.5 w-20" />
        ))}
      </div>
      {/* Data rows */}
      {Array.from({ length: rows }).map((_, r) => (
        <div
          key={r}
          className="border-t border-gray-800 px-4 py-3 flex gap-6"
        >
          {Array.from({ length: cols }).map((_, c) => (
            <Skeleton
              key={c}
              className={`h-3 ${c === 0 ? 'w-28' : c === 1 ? 'w-20' : 'w-14'}`}
            />
          ))}
        </div>
      ))}
    </div>
  )
}

// ── Timeline entry shape ──────────────────────────────────────────────────────
interface SkeletonTimelineProps {
  entries?: number
}

export function SkeletonTimeline({ entries = 3 }: SkeletonTimelineProps) {
  return (
    <div className="space-y-4">
      {Array.from({ length: entries }).map((_, i) => (
        <div
          key={i}
          className="rounded-[10px] bg-[var(--c-bg-surface)] border border-[var(--c-border)] px-5 py-4 space-y-3"
        >
          <div className="flex items-center gap-3">
            <Skeleton className="h-3 w-20" />
            <Skeleton className="h-5 w-28 rounded-full" />
            <Skeleton className="ml-auto h-5 w-16 rounded-full" />
          </div>
          <Skeleton className="h-8 w-full" />
        </div>
      ))}
    </div>
  )
}

// ── Analysis card shape ───────────────────────────────────────────────────────
export function SkeletonAnalysisCard() {
  return (
    <div className="rounded-[10px] bg-[var(--c-bg-surface)] border border-[var(--c-border)] px-5 py-4 space-y-3">
      <div className="flex items-center gap-3">
        <Skeleton className="h-3 w-16" />
        <Skeleton className="h-5 w-20 rounded-full" />
        <Skeleton className="h-3 w-12" />
      </div>
      <Skeleton className="h-4 w-3/4" />
    </div>
  )
}
