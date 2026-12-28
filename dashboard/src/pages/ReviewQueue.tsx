import { useQuery, useQueryClient } from '@tanstack/react-query'
import {
  AlertTriangle,
  CheckCircle2,
  ChevronLeft,
  ChevronRight,
  ClipboardList,
  XCircle,
} from 'lucide-react'
import { useState } from 'react'
import toast from 'react-hot-toast'
import { apiErrorMessage, conflictDetail, reviewApi } from '../api/client'
import CopyButton from '../components/CopyButton'
import ReviewModal, { type ReviewAction } from '../components/ReviewModal'
import { Skeleton } from '../components/Skeleton'
import type { PendingMigration, UnresolvedDLQ } from '../types'

const PAGE_SIZE = 10

// ── helpers ───────────────────────────────────────────────────────────────────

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

const DRIFT_BADGE: Record<string, string> = {
  ADDITIVE_SCALAR: 'bg-green-900/50 text-green-400 border-green-800',
  TYPE_WIDENING:   'bg-blue-900/50 text-blue-400 border-blue-800',
  LLM_GENERATED:  'bg-purple-900/50 text-purple-400 border-purple-800',
  JSONB_FALLBACK: 'bg-teal-900/50 text-teal-400 border-teal-800',
  TYPE_CONFLICT:  'bg-red-900/50 text-red-400 border-red-800',
}

// ── modal state ───────────────────────────────────────────────────────────────

interface ModalState {
  type: 'migration' | 'dlq'
  action: ReviewAction
  id: number
  description: string
  unrun?: boolean
}

// ── Paginator component ───────────────────────────────────────────────────────

interface PaginatorProps {
  page: number
  totalPages: number
  total: number
  onPrev: () => void
  onNext: () => void
}

function Paginator({ page, totalPages, total, onPrev, onNext }: PaginatorProps) {
  if (totalPages <= 1) return null
  const start = (page - 1) * PAGE_SIZE + 1
  const end = Math.min(page * PAGE_SIZE, total)
  return (
    <div className="flex items-center justify-between pt-2 border-t border-gray-800">
      <p className="text-xs text-gray-600">
        {start}–{end} of {total}
      </p>
      <div className="flex gap-1">
        <button
          onClick={onPrev}
          disabled={page === 1}
          className="flex items-center gap-1 rounded-md px-2 py-1 text-xs text-gray-500
                     hover:bg-[var(--c-bg-elevated)] hover:text-gray-300 transition-colors
                     disabled:opacity-30 disabled:cursor-not-allowed"
        >
          <ChevronLeft size={13} /> Prev
        </button>
        <span className="px-2 py-1 text-xs text-gray-600 tabular-nums">
          {page} / {totalPages}
        </span>
        <button
          onClick={onNext}
          disabled={page === totalPages}
          className="flex items-center gap-1 rounded-md px-2 py-1 text-xs text-gray-500
                     hover:bg-[var(--c-bg-elevated)] hover:text-gray-300 transition-colors
                     disabled:opacity-30 disabled:cursor-not-allowed"
        >
          Next <ChevronRight size={13} />
        </button>
      </div>
    </div>
  )
}

// ── skeleton column ───────────────────────────────────────────────────────────

function SkeletonColumn() {
  return (
    <div className="space-y-3">
      {Array.from({ length: 3 }).map((_, i) => (
        <div key={i} className="rounded-[10px] bg-[var(--c-bg-surface)] border border-[var(--c-border)] p-4 space-y-3">
          <div className="flex gap-3">
            <Skeleton className="h-3 w-16" />
            <Skeleton className="h-3 w-24" />
            <Skeleton className="h-5 w-20 rounded-full ml-auto" />
          </div>
          <Skeleton className="h-8 w-full" />
          <div className="flex gap-2">
            <Skeleton className="h-7 w-24 rounded-lg" />
            <Skeleton className="h-7 w-20 rounded-lg" />
          </div>
        </div>
      ))}
    </div>
  )
}

// ═══════════════════════════════════════════════════════════════════════════════
// Main page
// ═══════════════════════════════════════════════════════════════════════════════

export default function ReviewQueue() {
  const queryClient = useQueryClient()
  const [modal, setModal] = useState<ModalState | null>(null)
  const [submitting, setSubmitting] = useState(false)

  // Pagination state — independent per column
  const [migPage, setMigPage] = useState(1)
  const [dlqPage, setDlqPage] = useState(1)

  const { data, isLoading, error } = useQuery({
    queryKey: ['review-pending'],
    queryFn: reviewApi.pending,
    staleTime: 0,
  })

  const allMigrations = data?.pending_migrations ?? []
  const allDLQ = data?.unresolved_dlq ?? []
  const totalPending = allMigrations.length + allDLQ.length

  // Paginate
  const migTotalPages = Math.max(1, Math.ceil(allMigrations.length / PAGE_SIZE))
  const dlqTotalPages = Math.max(1, Math.ceil(allDLQ.length / PAGE_SIZE))
  const migSlice = allMigrations.slice((migPage - 1) * PAGE_SIZE, migPage * PAGE_SIZE)
  const dlqSlice = allDLQ.slice((dlqPage - 1) * PAGE_SIZE, dlqPage * PAGE_SIZE)

  // Reset page when data changes (e.g. after approving an item)
  // — handled naturally since slice re-computes from fresh data

  async function handleConfirm(reviewerName: string) {
    if (!modal) return
    setSubmitting(true)
    try {
      if (modal.type === 'migration') {
        const { executed } = await reviewApi.reviewMigration(modal.id, {
          action: modal.action as 'approve' | 'reject',
          reviewer_name: reviewerName,
        })
        toast.success(
          modal.action === 'approve'
            ? `Migration #${modal.id} approved by ${reviewerName}${
                executed ? '. The column type has been changed.' : ''}`
            : `Migration #${modal.id} rejected by ${reviewerName}`,
        )
      } else {
        await reviewApi.resolveDLQ(modal.id, { reviewer_name: reviewerName })
        toast.success(`DLQ #${modal.id} resolved by ${reviewerName}`)
      }
      await refreshQueue()
      setModal(null)
    } catch (err: unknown) {
      const refusal = conflictDetail(err)
      // Long enough to read: the server explains why nothing was changed.
      toast.error(refusal ?? apiErrorMessage(err), { duration: 10_000 })
      // Retrying a refusal would be refused again; after anything else it may work.
      if (refusal !== null) setModal(null)
      // The list may be out of date. Not awaited: the database may be down.
      void refreshQueue()
    } finally {
      setSubmitting(false)
    }
  }

  async function refreshQueue() {
    await queryClient.invalidateQueries({ queryKey: ['review-pending'] })
    await queryClient.invalidateQueries({ queryKey: ['stats'] })
  }

  return (
    <div className="h-full flex flex-col px-6 py-6 min-w-0">
      {/* ── Header ── */}
      <div className="flex items-center gap-3 mb-6 flex-shrink-0">
        <ClipboardList size={20} className="text-indigo-400" />
        <h1 className="text-2xl font-bold text-white">Review Queue</h1>
        {totalPending > 0 && (
          <span className="rounded-full bg-amber-900/60 border border-amber-700
                           px-2.5 py-0.5 text-xs font-semibold text-amber-300">
            {totalPending} pending
          </span>
        )}
      </div>

      {/* ── Error ── */}
      {error && (
        <div className="rounded-[10px] bg-red-950/30 border border-red-800 px-5 py-4 mb-6">
          <p className="text-sm text-red-400">Failed to load review queue.</p>
        </div>
      )}

      {/* ── All clear ── */}
      {!isLoading && !error && totalPending === 0 && (
        <div className="flex-1 flex flex-col items-center justify-center space-y-3 text-center">
          <CheckCircle2 size={40} className="text-green-600" />
          <p className="text-gray-400 font-medium">All clear</p>
          <p className="text-sm text-gray-600">
            No pending migrations or unresolved DLQ entries.
          </p>
        </div>
      )}

      {/* ── 2-column layout ── */}
      {(isLoading || totalPending > 0) && (
        <div className="flex-1 grid grid-cols-2 gap-6 min-h-0">

          {/* ── LEFT — Pending Migrations ── */}
          <div className="flex flex-col min-h-0">
            <div className="flex items-center justify-between mb-3 flex-shrink-0">
              <h2 className="text-xs font-semibold uppercase tracking-widest text-gray-500">
                Pending Migrations
              </h2>
              {!isLoading && (
                <span className="text-xs text-gray-600 tabular-nums">
                  {allMigrations.length} total
                </span>
              )}
            </div>

            {isLoading ? (
              <SkeletonColumn />
            ) : allMigrations.length === 0 ? (
              <div className="flex-1 flex items-center justify-center rounded-[10px]
                              border border-[var(--c-border)] bg-[color-mix(in_srgb,var(--c-bg-surface)_30%,transparent)]">
                <p className="text-sm text-gray-600">No pending migrations</p>
              </div>
            ) : (
              <div className="flex flex-col gap-3 flex-1">
                <ol className="space-y-3 flex-1">
                  {migSlice.map((m) => (
                    <MigrationCard
                      key={m.id}
                      migration={m}
                      onApprove={() =>
                        setModal({
                          type: 'migration', action: 'approve',
                          id: m.id, description: m.ddl_statement,
                          unrun: m.column_name != null,
                        })
                      }
                      onReject={() =>
                        setModal({
                          type: 'migration', action: 'reject',
                          id: m.id, description: m.ddl_statement,
                          unrun: m.column_name != null,
                        })
                      }
                    />
                  ))}
                </ol>
                <Paginator
                  page={migPage}
                  totalPages={migTotalPages}
                  total={allMigrations.length}
                  onPrev={() => setMigPage((p) => Math.max(1, p - 1))}
                  onNext={() => setMigPage((p) => Math.min(migTotalPages, p + 1))}
                />
              </div>
            )}
          </div>

          {/* ── RIGHT — Unresolved DLQ ── */}
          <div className="flex flex-col min-h-0">
            <div className="flex items-center justify-between mb-3 flex-shrink-0">
              <h2 className="text-xs font-semibold uppercase tracking-widest text-gray-500">
                Unresolved DLQ
              </h2>
              {!isLoading && (
                <span className="text-xs text-gray-600 tabular-nums">
                  {allDLQ.length} total
                </span>
              )}
            </div>

            {isLoading ? (
              <SkeletonColumn />
            ) : allDLQ.length === 0 ? (
              <div className="flex-1 flex items-center justify-center rounded-[10px]
                              border border-[var(--c-border)] bg-[color-mix(in_srgb,var(--c-bg-surface)_30%,transparent)]">
                <p className="text-sm text-gray-600">No unresolved DLQ entries</p>
              </div>
            ) : (
              <div className="flex flex-col gap-3 flex-1">
                <ol className="space-y-3 flex-1">
                  {dlqSlice.map((entry) => (
                    <DLQCard
                      key={entry.id}
                      entry={entry}
                      onResolve={() =>
                        setModal({
                          type: 'dlq', action: 'resolve',
                          id: entry.id,
                          description: entry.last_attempted_sql ?? entry.failure_reason,
                        })
                      }
                    />
                  ))}
                </ol>
                <Paginator
                  page={dlqPage}
                  totalPages={dlqTotalPages}
                  total={allDLQ.length}
                  onPrev={() => setDlqPage((p) => Math.max(1, p - 1))}
                  onNext={() => setDlqPage((p) => Math.min(dlqTotalPages, p + 1))}
                />
              </div>
            )}
          </div>

        </div>
      )}

      {/* ── Modal ── */}
      {modal && (
        <ReviewModal
          action={modal.action}
          description={modal.description}
          unrun={modal.unrun}
          onConfirm={handleConfirm}
          onCancel={() => setModal(null)}
          loading={submitting}
        />
      )}
    </div>
  )
}

// ═══════════════════════════════════════════════════════════════════════════════
// Migration card
// ═══════════════════════════════════════════════════════════════════════════════

interface MigrationCardProps {
  migration: PendingMigration
  onApprove: () => void
  onReject: () => void
}

function MigrationCard({ migration: m, onApprove, onReject }: MigrationCardProps) {
  const approvable = m.approvable !== false
  const reasonId = `approve-blocked-${m.id}`

  return (
    <li className="rounded-[10px] bg-[var(--c-bg-surface)] border border-amber-900/40 overflow-hidden">
      {/* Top bar */}
      <div className="flex flex-wrap items-center gap-2 px-4 py-2.5 border-b border-gray-800">
        <span
          className="text-xs text-gray-500 cursor-default"
          title={new Date(m.applied_at).toLocaleString()}
        >
          {relativeTime(m.applied_at)}
        </span>
        <span className="font-mono text-xs text-indigo-300 truncate max-w-[80px]"
          title={m.table_name}>
          {m.table_name}
        </span>
        <span
          className={`rounded-full border px-2 py-0.5 text-xs font-medium ml-auto
                      ${DRIFT_BADGE[m.drift_type] ?? 'bg-gray-800 text-gray-400 border-gray-700'}`}
        >
          {m.drift_type}
        </span>
        {m.llm_generated && (
          <span className="rounded-full px-2 py-0.5 text-xs font-medium
                           bg-purple-900/40 text-purple-300 border border-purple-800">
            LLM
          </span>
        )}
      </div>

      {/* DDL */}
      <div className="px-4 py-3 space-y-2.5">
        <div className="relative group">
          <pre className="rounded-md bg-gray-950 border border-gray-800 px-3 py-2 pr-16
                          text-xs font-mono text-green-300 overflow-x-auto whitespace-pre-wrap
                          max-h-20">
            {m.ddl_statement}
          </pre>
          <div className="absolute top-1.5 right-1.5 opacity-0 group-hover:opacity-100 focus-within:opacity-100 transition-opacity">
            <CopyButton text={m.ddl_statement} />
          </div>
        </div>

        {m.semantic_note && (
          <p className="text-xs text-gray-500 italic line-clamp-2"
            title={m.semantic_note}>
            {m.semantic_note}
          </p>
        )}

        <div className="flex gap-2">
          <button
            onClick={onApprove}
            disabled={!approvable}
            aria-describedby={approvable ? undefined : reasonId}
            className="flex items-center gap-1.5 rounded-lg bg-green-700/30 border border-green-700
                       px-3 py-1.5 text-xs font-medium text-green-300
                       enabled:hover:bg-green-700/50 transition-colors
                       disabled:opacity-40 disabled:cursor-not-allowed"
          >
            <CheckCircle2 size={12} /> Approve
          </button>
          <button
            onClick={onReject}
            className="flex items-center gap-1.5 rounded-lg bg-red-700/30 border border-red-700
                       px-3 py-1.5 text-xs font-medium text-red-300
                       hover:bg-red-700/50 transition-colors"
          >
            <XCircle size={12} /> Reject
          </button>
        </div>

        {!approvable && (
          <p id={reasonId} className="text-xs text-amber-300">
            This proposal would not change the column&apos;s type, so it can only be rejected.
          </p>
        )}
      </div>
    </li>
  )
}

// ═══════════════════════════════════════════════════════════════════════════════
// DLQ card
// ═══════════════════════════════════════════════════════════════════════════════

interface DLQCardProps {
  entry: UnresolvedDLQ
  onResolve: () => void
}

function DLQCard({ entry, onResolve }: DLQCardProps) {
  const [showPayload, setShowPayload] = useState(false)
  const [showTrace, setShowTrace] = useState(false)

  return (
    <li className="rounded-[10px] bg-[var(--c-bg-surface)] border border-red-900/40 overflow-hidden">
      {/* Top bar */}
      <div className="flex flex-wrap items-center gap-2 px-4 py-2.5 border-b border-gray-800">
        <span
          className="text-xs text-gray-500 cursor-default"
          title={new Date(entry.failed_at).toLocaleString()}
        >
          {relativeTime(entry.failed_at)}
        </span>
        <span className="font-mono text-xs text-indigo-300 truncate max-w-[80px]"
          title={entry.target_table}>
          {entry.target_table}
        </span>
        <span className="rounded-full bg-red-900/50 border border-red-800
                         px-2 py-0.5 text-xs font-medium text-red-400 ml-auto truncate max-w-[120px]"
          title={entry.failure_reason}>
          {entry.failure_reason}
        </span>
        <span className="text-xs text-gray-600 flex-shrink-0">
          {entry.retry_count}×
        </span>
      </div>

      {/* Body */}
      <div className="px-4 py-3 space-y-2.5">
        {entry.pg_error_message && (
          <div className="rounded-md bg-red-950/30 border border-red-900 px-3 py-2">
            <p className="text-xs font-mono text-red-300 line-clamp-2"
              title={entry.pg_error_message}>
              {entry.pg_error_message}
            </p>
          </div>
        )}

        {entry.last_attempted_sql && (
          <div className="relative group">
            <pre className="rounded-md bg-gray-950 border border-gray-800 px-3 py-2 pr-16
                            text-xs font-mono text-amber-300 overflow-x-auto whitespace-pre-wrap
                            max-h-20">
              {entry.last_attempted_sql}
            </pre>
            <div className="absolute top-1.5 right-1.5 opacity-0 group-hover:opacity-100 focus-within:opacity-100 transition-opacity">
              <CopyButton text={entry.last_attempted_sql} />
            </div>
          </div>
        )}

        {/* Expandable payload */}
        <button
          onClick={() => setShowPayload((v) => !v)}
          aria-expanded={showPayload}
          className="text-xs text-gray-600 hover:text-gray-400 transition-colors"
        >
          {showPayload ? '▼ Hide payload' : '▶ Raw payload'}
        </button>
        {showPayload && (
          <pre className="rounded-md bg-gray-950 border border-gray-800 px-3 py-2
                          text-xs font-mono text-gray-400 overflow-x-auto whitespace-pre-wrap
                          max-h-32">
            {JSON.stringify(entry.raw_payload, null, 2)}
          </pre>
        )}

        {/* Expandable traceback */}
        {entry.pg_traceback && (
          <>
            <button
              onClick={() => setShowTrace((v) => !v)}
              aria-expanded={showTrace}
              className="text-xs text-gray-600 hover:text-gray-400 transition-colors"
            >
              {showTrace ? '▼ Hide traceback' : '▶ Traceback'}
            </button>
            {showTrace && (
              <pre className="rounded-md bg-gray-950 border border-gray-800 px-3 py-2
                              text-xs font-mono text-gray-500 overflow-x-auto whitespace-pre-wrap
                              max-h-32">
                {entry.pg_traceback}
              </pre>
            )}
          </>
        )}

        <div className="flex gap-2 pt-0.5">
          <button
            onClick={onResolve}
            className="flex items-center gap-1.5 rounded-lg bg-[color-mix(in_srgb,var(--c-accent)_30%,transparent)] border border-[var(--c-accent)]
                       px-3 py-1.5 text-xs font-medium text-indigo-300
                       hover:bg-[color-mix(in_srgb,var(--c-accent)_50%,transparent)] transition-colors"
          >
            <AlertTriangle size={12} /> Mark Resolved
          </button>
        </div>
      </div>
    </li>
  )
}
