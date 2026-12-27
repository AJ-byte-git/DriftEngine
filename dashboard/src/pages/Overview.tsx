import { useQuery } from '@tanstack/react-query'
import { ArrowRight } from 'lucide-react'
import toast from 'react-hot-toast'
import { useNavigate } from 'react-router-dom'
import { api } from '../api/client'
import RefreshButton from '../components/RefreshButton'
import { SkeletonCard } from '../components/Skeleton'
import StatCard from '../components/StatCard'

export default function Overview() {
  const navigate = useNavigate()

  const {
    data: health,
    isFetching: healthFetching,
    refetch: refetchHealth,
    dataUpdatedAt: healthUpdatedAt,
  } = useQuery({
    queryKey: ['health'],
    queryFn: api.health,
    // No auto-refresh — only on page load and manual refresh
    staleTime: Infinity,
  })

  const {
    data: stats,
    isFetching: statsFetching,
    refetch: refetchStats,
  } = useQuery({
    queryKey: ['stats'],
    queryFn: api.stats,
    staleTime: Infinity,
  })

  const {
    data: dbList,
  } = useQuery({
    queryKey: ['databases'],
    queryFn: api.databases,
    staleTime: Infinity,
  })

  const isFetching = healthFetching || statsFetching

  function handleRefresh() {
    void toast.promise(
      Promise.all([refetchHealth(), refetchStats()]),
      {
        loading: 'Refreshing…',
        success: 'Stats refreshed',
        error: 'Refresh failed',
      }
    )
  }

  function secondsAgo(ts: number) {
    const diff = Math.floor((Date.now() - ts) / 1000)
    if (diff < 5) return 'just now'
    if (diff < 60) return `${diff}s ago`
    return `${Math.floor(diff / 60)}m ago`
  }

  return (
    <div className="p-8 space-y-8 max-w-5xl">
      {/* Header */}
      <div className="flex items-center justify-between">
        <h1 className="text-2xl font-bold text-white">Overview</h1>
        <RefreshButton onClick={handleRefresh} loading={isFetching} />
      </div>

      {/* Health Panel */}
      <section>
        <h2 className="mb-3 text-xs font-semibold uppercase tracking-widest text-gray-500">
          System Health
        </h2>
        <div className="rounded-[10px] bg-[var(--c-bg-surface)] border border-[var(--c-border)] px-6 py-5">
          <div className="flex flex-wrap items-center gap-6">
            {healthFetching && !health ? (
              <>
                <div className="animate-pulse flex items-center gap-2">
                  <div className="h-2.5 w-2.5 rounded-full bg-gray-700" />
                  <div className="h-3 w-16 rounded bg-gray-800" />
                  <div className="h-5 w-10 rounded-full bg-gray-800" />
                </div>
                <div className="animate-pulse flex items-center gap-2">
                  <div className="h-2.5 w-2.5 rounded-full bg-gray-700" />
                  <div className="h-3 w-20 rounded bg-gray-800" />
                  <div className="h-5 w-10 rounded-full bg-gray-800" />
                </div>
              </>
            ) : (
              <>
                <StatusBadge label="API" status={health?.api ?? 'unknown'} />
                <StatusBadge label="Database" status={health?.database ?? 'unknown'} />
                {health?.error && (
                  <p className="text-xs text-red-400 ml-2">{health.error}</p>
                )}
              </>
            )}
            {healthUpdatedAt > 0 && (
              <p className="ml-auto text-xs text-gray-600">
                Last checked: {secondsAgo(healthUpdatedAt)}
              </p>
            )}
          </div>
        </div>
      </section>

      {/* Stats Grid */}
      <section>
        <h2 className="mb-3 text-xs font-semibold uppercase tracking-widest text-gray-500">
          System Stats
        </h2>
        {statsFetching && !stats ? (
          <div className="grid grid-cols-2 sm:grid-cols-3 lg:grid-cols-4 gap-4">
            {Array.from({ length: 7 }).map((_, i) => <SkeletonCard key={i} />)}
          </div>
        ) : stats ? (
          <div className="grid grid-cols-2 sm:grid-cols-3 lg:grid-cols-4 gap-4">
            <StatCard label="User Tables" value={stats.total_tables} />
            <StatCard label="Total Migrations" value={stats.total_migrations} />
            <StatCard label="Pending Review" value={stats.pending_review_count} alertColor="text-amber-400" />
            <StatCard label="DLQ Records" value={stats.dlq_count} alertColor="text-red-400" />
            <StatCard label="Vector Memory" value={stats.vector_memory_count} />
            <StatCard label="Semantic Graph" value={stats.semantic_graph_entries} />
            <StatCard label="Stale Columns" value={stats.stale_column_candidates} alertColor="text-amber-400" />
          </div>
        ) : (
          <div className="rounded-[10px] bg-[var(--c-bg-surface)] border border-[var(--c-border)] px-6 py-8 text-center text-gray-600">
            Stats unavailable
          </div>
        )}
      </section>

      {/* Database Jump */}
      <section>
        <h2 className="mb-3 text-xs font-semibold uppercase tracking-widest text-gray-500">
          Quick Navigation
        </h2>
        <div className="flex items-center gap-3 rounded-[10px] bg-[var(--c-bg-surface)] border border-[var(--c-border)] px-6 py-4">
          <span className="text-sm text-gray-400 flex items-center gap-1.5">
              Jump to database <ArrowRight size={13} />
            </span>
          <select
            aria-label="Jump to database"
            className="rounded-md bg-gray-800 border border-gray-700 px-3 py-1.5 text-sm
                       text-gray-100 focus:outline-none focus:ring-2 focus:ring-indigo-500"
            defaultValue=""
            onChange={(e) => {
              if (e.target.value) {
                navigate(`/explorer?db=${encodeURIComponent(e.target.value)}`)
              }
            }}
          >
            <option value="" disabled>
              Select a database…
            </option>
            {dbList?.databases.map((db) => (
              <option key={db} value={db}>
                {db}
              </option>
            ))}
          </select>
        </div>
      </section>
    </div>
  )
}

// ── Local sub-component ───────────────────────────────────────────────────────

function StatusBadge({ label, status }: { label: string; status: string }) {
  const isOk = status === 'ok'
  return (
    <div className="flex items-center gap-2">
      <span
        className={`h-2.5 w-2.5 rounded-full ${isOk ? 'bg-[var(--c-success)]' : status === 'unknown' ? 'bg-gray-600' : 'bg-[var(--c-error)]'}`}
      />
      <span className="text-sm text-gray-300">{label}</span>
      <span
        className={`rounded-full px-2 py-0.5 text-xs font-medium ${
          isOk
            ? 'bg-green-900/50 text-green-400'
            : status === 'unknown'
              ? 'bg-gray-800 text-gray-500'
              : 'bg-red-900/50 text-red-400'
        }`}
      >
        {status}
      </span>
    </div>
  )
}
