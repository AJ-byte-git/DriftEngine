/**
 * ReviewModal
 * ─────────────────────────────────────────────────────────────────────────────
 * Shared modal for three actions:
 *   - approve  → runs a change that never ran, sets migration status = APPLIED
 *   - reject   → sets migration status = ROLLED_BACK
 *   - resolve  → marks DLQ entry resolved = TRUE
 *
 * Renders as a centered overlay. Caller passes onConfirm which receives the
 * reviewer name. Caller handles the actual API call + loading state.
 */

import { useEffect, useRef, useState } from 'react'
import { CheckCircle2, X, XCircle, CheckCheck } from 'lucide-react'
import type { LucideIcon } from 'lucide-react'

export type ReviewAction = 'approve' | 'reject' | 'resolve'

interface ReviewModalProps {
  action: ReviewAction
  description: string
  /** A change that never ran: approving runs it, rejecting is remembered for its column. */
  unrun?: boolean
  onConfirm: (reviewerName: string) => void
  onCancel: () => void
  loading?: boolean
}

const CONFIG: Record<
  ReviewAction,
  { title: string; confirmLabel: string; confirmClass: string; Icon: LucideIcon }
> = {
  approve: {
    title: 'Approve Migration',
    confirmLabel: 'Approve',
    confirmClass: 'bg-green-600 hover:bg-green-500',
    Icon: CheckCircle2,
  },
  reject: {
    title: 'Reject Migration',
    confirmLabel: 'Reject',
    confirmClass: 'bg-red-600 hover:bg-red-500',
    Icon: XCircle,
  },
  resolve: {
    title: 'Mark as Resolved',
    confirmLabel: 'Mark Resolved',
    confirmClass: 'bg-[var(--c-accent)] hover:bg-[var(--c-accent-hover)]',
    Icon: CheckCheck,
  },
}

export default function ReviewModal({
  action,
  description,
  unrun = false,
  onConfirm,
  onCancel,
  loading = false,
}: ReviewModalProps) {
  const [name, setName] = useState('')
  const inputRef = useRef<HTMLInputElement>(null)
  const dialogRef = useRef<HTMLDivElement>(null)
  const { title, confirmLabel, confirmClass, Icon } = CONFIG[action]

  // Auto-focus the name input when modal opens; on close, return to the button that
  // opened it, if its card is still there.
  useEffect(() => {
    const opener = document.activeElement
    inputRef.current?.focus()
    return () => {
      if (opener instanceof HTMLElement && opener.isConnected) opener.focus()
    }
  }, [])

  // Saving disables the button that had the focus: keep it in the dialog.
  useEffect(() => {
    const active = document.activeElement
    if (!dialogRef.current?.contains(active) || active?.matches(':disabled')) {
      inputRef.current?.focus()
    }
  }, [loading])

  // Escape closes. Tab wraps at both ends, and comes back if a click on plain text
  // or the backdrop has left the focus outside.
  useEffect(() => {
    function handleKey(e: KeyboardEvent) {
      if (e.key === 'Escape') onCancel()
      const dialog = dialogRef.current
      if (e.key !== 'Tab' || !dialog) return
      const controls = dialog.querySelectorAll<HTMLElement>('button:enabled, input:enabled')
      const first = controls[0]
      const last = controls[controls.length - 1]
      const active = document.activeElement
      if (!dialog.contains(active) || active === (e.shiftKey ? first : last)) {
        e.preventDefault()
        ;(e.shiftKey ? last : first)?.focus()
      }
    }
    window.addEventListener('keydown', handleKey)
    return () => window.removeEventListener('keydown', handleKey)
  }, [onCancel])

  function handleSubmit(e: React.FormEvent) {
    e.preventDefault()
    if (name.trim()) onConfirm(name.trim())
  }

  return (
    /* Backdrop */
    <div
      className="fixed inset-0 z-50 flex items-center justify-center bg-black/60 backdrop-blur-sm"
      onClick={(e) => { if (e.target === e.currentTarget) onCancel() }}
    >
      {/* Panel */}
      <div
        ref={dialogRef}
        role="dialog"
        aria-modal="true"
        aria-labelledby="review-modal-title"
        className="w-full max-w-md rounded-2xl bg-gray-900 border border-gray-700 shadow-2xl mx-4"
      >
        {/* Header */}
        <div className="flex items-center justify-between px-6 py-4 border-b border-gray-800">
          <div className="flex items-center gap-2.5">
            <Icon size={16} className="text-gray-400" />
            <h2 id="review-modal-title" className="text-sm font-semibold text-white">{title}</h2>
          </div>
          <button
            onClick={onCancel}
            aria-label="Close"
            className="text-gray-600 hover:text-gray-300 transition-colors"
          >
            <X size={16} />
          </button>
        </div>

        {/* Body */}
        <form onSubmit={handleSubmit} className="px-6 py-5 space-y-4">
          {/* Description */}
          <div>
            <p className="text-xs text-gray-500 mb-1.5 uppercase tracking-widest font-semibold">
              {action === 'resolve' ? 'DLQ Entry' : 'DDL Statement'}
            </p>
            <pre className="rounded-lg bg-gray-950 border border-gray-800 px-3 py-2.5
                            text-xs font-mono text-green-300 overflow-x-auto whitespace-pre-wrap
                            max-h-28">
              {description}
            </pre>
          </div>

          {/* Action note */}
          {action === 'approve' && (
            <p className="text-xs text-amber-400 bg-amber-950/30 border border-amber-900
                           rounded-lg px-3 py-2">
              {unrun
                ? '⚠ Approving changes the column type in the database now, and this cannot be undone from here. Payloads already in the dead-letter queue are not replayed.'
                : 'This change has already run. Approving only records your review.'}
            </p>
          )}

          {action === 'reject' && (
            <p className="text-xs text-amber-400 bg-amber-950/30 border border-amber-900
                           rounded-lg px-3 py-2">
              {unrun
                ? '⚠ Rejecting is permanent for this column: no change will be proposed for it again, and this cannot be undone here. Payloads that conflict with it will keep going to the dead-letter queue.'
                : '⚠ This records the rejection but does not auto-rollback the schema. Manual DDL remediation may be required.'}
            </p>
          )}

          {action === 'resolve' && (
            <p className="text-xs text-indigo-400 bg-indigo-950/30 border border-indigo-900
                           rounded-lg px-3 py-2">
              This marks the entry as handled. The original payload is not re-ingested.
            </p>
          )}

          {/* Reviewer name input */}
          <div>
            <label htmlFor="reviewer-name" className="block text-xs font-semibold uppercase tracking-widest
                               text-gray-500 mb-1.5">
              Your name
            </label>
            <input
              id="reviewer-name"
              ref={inputRef}
              type="text"
              value={name}
              onChange={(e) => setName(e.target.value)}
              placeholder="e.g. Jane Smith"
              required
              className="w-full rounded-lg bg-gray-800 border border-gray-700 px-3 py-2
                         text-sm text-gray-100 placeholder-gray-600
                         focus:outline-none focus:ring-2 focus:ring-indigo-500"
            />
          </div>

          {/* Actions */}
          <div className="flex gap-3 pt-1">
            <button
              type="button"
              onClick={onCancel}
              disabled={loading}
              className="flex-1 rounded-lg bg-gray-800 px-4 py-2 text-sm text-gray-300
                         hover:bg-gray-700 transition-colors disabled:opacity-50"
            >
              Cancel
            </button>
            <button
              type="submit"
              disabled={!name.trim() || loading}
              className={`flex-1 flex items-center justify-center gap-2 rounded-lg px-4 py-2
                          text-sm font-semibold text-white transition-colors
                          disabled:opacity-40 disabled:cursor-not-allowed ${confirmClass}`}
            >
              {loading && (
                <span className="h-3.5 w-3.5 rounded-full border-2 border-white/30
                                 border-t-white animate-spin" />
              )}
              {loading ? 'Saving…' : confirmLabel}
            </button>
          </div>
        </form>
      </div>
    </div>
  )
}
