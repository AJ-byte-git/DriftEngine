/**
 * ExecutionTrace
 * ─────────────────────────────────────────────────────────────────────────────
 * Renders a post-execution node-by-node timeline from the trace fields
 * returned by POST /ingest.
 *
 * Each node is shown as a step in a vertical timeline:
 *   Inspector → Semantic → DDL → Validation → Execution → Healing → Memory
 *
 * Nodes that did not run are shown dimmed (skipped).
 * Nodes that ran show their key decisions expanded inline.
 * Each step is independently collapsible.
 */

import { useState } from 'react'
import {
  AlertTriangle,
  CheckCircle2,
  ChevronDown,
  ChevronUp,
  CircleDashed,
  Database,
  GitBranch,
  HeartPulse,
  MemoryStick,
  Search,
  ShieldCheck,
  XCircle,
  Zap,
} from 'lucide-react'
import type {
  IngestResponse,
  TraceDriftItem,
  TraceDDLProposal,
} from '../types'

// ── Props ─────────────────────────────────────────────────────────────────────

interface ExecutionTraceProps {
  result: IngestResponse
}

// ── Drift type styling ────────────────────────────────────────────────────────

const DRIFT_BADGE: Record<string, string> = {
  NO_DRIFT:      'bg-gray-800 text-gray-400 border-gray-700',
  NEW_SCALAR:    'bg-green-900/50 text-green-400 border-green-800',
  NEW_NESTED:    'bg-purple-900/50 text-purple-400 border-purple-800',
  TYPE_WIDENING: 'bg-blue-900/50 text-blue-400 border-blue-800',
  TYPE_CONFLICT: 'bg-red-900/50 text-red-400 border-red-800',
}

// ── Step wrapper ──────────────────────────────────────────────────────────────

type StepStatus = 'ok' | 'warn' | 'error' | 'skipped'

interface StepProps {
  icon: React.ReactNode
  label: string
  status: StepStatus
  isLast?: boolean
  children?: React.ReactNode
}

function Step({ icon, label, status, isLast = false, children }: StepProps) {
  const [open, setOpen] = useState(true)

  const dotColour: Record<StepStatus, string> = {
    ok:      'bg-[var(--c-success)] ring-green-900',
    warn:    'bg-[var(--c-warning)] ring-amber-900',
    error:   'bg-[var(--c-error)] ring-red-900',
    skipped: 'bg-[var(--c-text-disabled)] ring-[var(--c-border)]',
  }

  const labelColour: Record<StepStatus, string> = {
    ok:      'text-[var(--c-text-primary)]',
    warn:    'text-amber-300',
    error:   'text-red-400',
    skipped: 'text-gray-500',
  }

  const statusIcon: Record<StepStatus, React.ReactNode> = {
    ok:      <CheckCircle2 size={13} className="text-green-400" />,
    warn:    <AlertTriangle size={13} className="text-amber-400" />,
    error:   <XCircle size={13} className="text-red-400" />,
    skipped: <CircleDashed size={13} className="text-gray-500" />,
  }

  return (
    <li className="flex gap-3">
      {/* Connector column */}
      <div className="flex flex-col items-center flex-shrink-0 w-5 mt-1">
        <div className={`h-2.5 w-2.5 rounded-full ring-2 flex-shrink-0 ${dotColour[status]}`} />
        {!isLast && <div className="flex-1 w-px bg-[var(--c-border)] mt-1" />}
      </div>

      {/* Card */}
      <div className={`flex-1 mb-3 rounded-[10px] border ${
        status === 'skipped'
          ? 'border-[color-mix(in_srgb,var(--c-border)_50%,transparent)] bg-[color-mix(in_srgb,var(--c-bg-surface)_30%,transparent)]'
          : 'border-[var(--c-border)] bg-[var(--c-bg-surface)]'
      }`}>
        {/* Header row */}
        <button
          onClick={() => status !== 'skipped' && setOpen(o => !o)}
          disabled={status === 'skipped' || !children}
          aria-expanded={children && status !== 'skipped' ? open : undefined}
          className="w-full flex items-center gap-2.5 px-4 py-2.5 text-left"
        >
          <span className={status === 'skipped' ? 'text-gray-700' : 'text-gray-400'}>
            {icon}
          </span>
          <span className={`text-sm font-medium flex-1 ${labelColour[status]}`}>
            {label}
          </span>
          <span className="flex-shrink-0">{statusIcon[status]}</span>
          {status !== 'skipped' && children && (
            <span className="text-gray-700 flex-shrink-0">
              {open ? <ChevronUp size={13} /> : <ChevronDown size={13} />}
            </span>
          )}
        </button>

        {/* Body */}
        {open && status !== 'skipped' && children && (
          <div className="border-t border-[var(--c-border)] px-4 py-3 space-y-2.5">
            {children}
          </div>
        )}
      </div>
    </li>
  )
}

// ── Small helpers ─────────────────────────────────────────────────────────────

function Badge({ text, className }: { text: string; className: string }) {
  return (
    <span className={`inline-block rounded border px-1.5 py-0.5 text-xs font-medium ${className}`}>
      {text}
    </span>
  )
}

function Mono({ children }: { children: React.ReactNode }) {
  return (
    <code className="rounded bg-gray-800 px-1.5 py-0.5 font-mono text-xs text-indigo-300">
      {children}
    </code>
  )
}

function DriftItemRow({ item }: { item: TraceDriftItem }) {
  return (
    <div className="flex flex-wrap items-center gap-2 text-xs">
      <Mono>{item.column_name}</Mono>
      <Badge
        text={item.drift_type}
        className={DRIFT_BADGE[item.drift_type] ?? 'bg-gray-800 text-gray-400 border-gray-700'}
      />
      {item.existing_pg_type && (
        <>
          <span className="text-gray-600">{item.existing_pg_type}</span>
          <span className="text-gray-700">→</span>
        </>
      )}
      {item.inferred_pg_type && (
        <span className="text-cyan-400 font-mono">{item.inferred_pg_type}</span>
      )}
      {item.value_sample && (
        <span className="text-gray-600 truncate max-w-xs" title={item.value_sample}>
          sample: {item.value_sample.slice(0, 60)}{item.value_sample.length > 60 ? '…' : ''}
        </span>
      )}
    </div>
  )
}

function DDLRow({ proposal }: { proposal: TraceDDLProposal }) {
  return (
    <div className="space-y-1">
      <div className="flex flex-wrap items-center gap-2">
        <Mono>{proposal.column_name}</Mono>
        <Badge text={proposal.drift_type_label}
          className="bg-gray-800 text-gray-400 border-gray-700" />
        {proposal.llm_generated && (
          <Badge text="LLM" className="bg-purple-900/40 text-purple-300 border-purple-800" />
        )}
        {proposal.requires_human_review && (
          <Badge text="REVIEW REQUIRED" className="bg-amber-900/40 text-amber-300 border-amber-800" />
        )}
      </div>
      <pre className="rounded bg-gray-950 border border-gray-800 px-3 py-2
                      text-xs font-mono text-green-300 overflow-x-auto whitespace-pre-wrap">
        {proposal.ddl_statement}
      </pre>
    </div>
  )
}

// ── Main component ────────────────────────────────────────────────────────────

export default function ExecutionTrace({ result }: ExecutionTraceProps) {
  const {
    trace_inspector: inspector,
    trace_semantic: semantic,
    trace_ddl: ddl,
    trace_validation: validation,
    trace_execution: execution,
    trace_healing: healing,
    trace_memory: memory,
  } = result

  // ── 1. Inspector ──────────────────────────────────────────────────────────
  const inspectorStatus: StepStatus = inspector
    ? inspector.has_drift ? 'warn' : 'ok'
    : 'skipped'

  const inspectorLabel = inspector
    ? inspector.has_drift
      ? `Inspector — ${inspector.drift_items.length} drift item${inspector.drift_items.length !== 1 ? 's' : ''} detected`
      : 'Inspector — no drift detected'
    : 'Inspector — skipped'

  // ── 2. Semantic ───────────────────────────────────────────────────────────
  const semanticLabel = semantic
    ? `Semantic — ${Object.keys(semantic.layer1_overrides).length} Layer 1 override${Object.keys(semantic.layer1_overrides).length !== 1 ? 's' : ''}, ${semantic.rag_examples_count} RAG example${semantic.rag_examples_count !== 1 ? 's' : ''}`
    : 'Semantic — skipped (no nested/conflict drift)'

  // ── 3. DDL ────────────────────────────────────────────────────────────────
  const ddlLabel = ddl
    ? `DDL — ${ddl.length} proposal${ddl.length !== 1 ? 's' : ''} generated`
    : 'DDL — skipped'

  const ddlStatus: StepStatus = ddl
    ? ddl.some(p => p.requires_human_review) ? 'warn' : 'ok'
    : 'skipped'

  // ── 4. Validation ─────────────────────────────────────────────────────────
  const validationLabel = validation
    ? validation.passed
      ? 'Validation — passed all 3 checks'
      : `Validation — failed at ${validation.failure_stage}`
    : 'Validation — skipped'

  const validationStatus: StepStatus = validation
    ? validation.passed ? 'ok' : 'error'
    : 'skipped'

  // ── 5. Execution ──────────────────────────────────────────────────────────
  const executionLabel = execution
    ? execution.error
      ? `Execution — INSERT failed`
      : `Execution — DDL applied, INSERT executed (${execution.bound_values_count} columns)`
    : 'Execution — skipped'

  const executionStatus: StepStatus = execution
    ? execution.error ? 'error' : 'ok'
    : 'skipped'

  // ── 6. Healing ────────────────────────────────────────────────────────────
  const healingLabel = healing
    ? `Healing — ${healing.heal_attempts} attempt${healing.heal_attempts !== 1 ? 's' : ''}`
    : 'Healing — not triggered'

  const healingStatus: StepStatus = healing ? 'warn' : 'skipped'

  // ── 7. Memory ─────────────────────────────────────────────────────────────
  const memoryLabel = memory
    ? memory.memory_written
      ? 'Memory — outcomes written to pgvector'
      : 'Memory — write failed or skipped'
    : 'Memory — skipped'

  const memoryStatus: StepStatus = memory
    ? memory.memory_written ? 'ok' : 'warn'
    : 'skipped'

  return (
    <div className="space-y-1">
      <h3 className="text-xs font-semibold uppercase tracking-widest text-gray-500 mb-4">
        Execution Trace
      </h3>

      <ol className="relative">

        {/* ── 1. Inspector ── */}
        <Step icon={<Search size={15} />} label={inspectorLabel} status={inspectorStatus}>
          {inspector && (
            <div className="space-y-2">
              <p className="text-xs text-gray-500">
                Table: <Mono>{inspector.target_table}</Mono>
              </p>
              {inspector.drift_items.length === 0 ? (
                <p className="text-xs text-gray-600">All columns matched — direct INSERT path.</p>
              ) : (
                <div className="space-y-1.5">
                  {inspector.drift_items.map(item => (
                    <DriftItemRow key={item.column_name} item={item} />
                  ))}
                </div>
              )}
            </div>
          )}
        </Step>

        {/* ── 2. Semantic ── */}
        <Step icon={<GitBranch size={15} />} label={semanticLabel}
          status={semantic ? 'ok' : 'skipped'}>
          {semantic && (
            <div className="space-y-3">
              {/* Layer 1 overrides */}
              {Object.keys(semantic.layer1_overrides).length > 0 ? (
                <div>
                  <p className="text-xs text-gray-500 mb-1.5">Layer 1 overrides</p>
                  <div className="flex flex-wrap gap-2">
                    {Object.entries(semantic.layer1_overrides).map(([col, type]) => (
                      <div key={col} className="flex items-center gap-1.5 text-xs">
                        <Mono>{col}</Mono>
                        <span className="text-gray-700">→</span>
                        <span className="text-cyan-400 font-mono">{type}</span>
                      </div>
                    ))}
                  </div>
                </div>
              ) : (
                <p className="text-xs text-gray-600">No Layer 1 naming convention matches.</p>
              )}

              {/* RAG examples */}
              <div>
                <p className="text-xs text-gray-500 mb-1.5">
                  Layer 2 RAG — {semantic.rag_examples_count} example{semantic.rag_examples_count !== 1 ? 's' : ''} retrieved
                  {' '}via <span className="text-indigo-400">{semantic.embedding_model_used}</span>
                </p>
                {semantic.rag_examples.length > 0 && (
                  <div className="space-y-1">
                    {semantic.rag_examples.map((ex, i) => (
                      <div key={i} className="flex items-start gap-2 text-xs text-gray-500">
                        <Badge text={ex.record_type}
                          className="bg-gray-800 text-gray-500 border-gray-700 flex-shrink-0" />
                        <span className="truncate">{ex.content}</span>
                        <span className="flex-shrink-0 text-gray-700">
                          {(ex.similarity_score * 100).toFixed(1)}%
                        </span>
                      </div>
                    ))}
                  </div>
                )}
              </div>

              {/* Graph hints */}
              {semantic.graph_hints_count > 0 && (
                <div>
                  <p className="text-xs text-gray-500 mb-1.5">
                    Layer 3 — {semantic.graph_hints_count} cross-table hint{semantic.graph_hints_count !== 1 ? 's' : ''}
                  </p>
                  <div className="space-y-1">
                    {semantic.graph_hints.map((h, i) => (
                      <div key={i} className="flex flex-wrap items-center gap-1.5 text-xs">
                        <Mono>{h.source_table}.{h.source_column}</Mono>
                        <span className="text-gray-700">↔</span>
                        <Mono>{h.related_table}.{h.related_column}</Mono>
                        <Badge text={h.relationship_type}
                          className="bg-teal-900/40 text-teal-400 border-teal-800" />
                        <span className="text-gray-600">
                          {(h.confidence * 100).toFixed(0)}% confidence
                        </span>
                      </div>
                    ))}
                  </div>
                </div>
              )}
            </div>
          )}
        </Step>

        {/* ── 3. DDL ── */}
        <Step icon={<Database size={15} />} label={ddlLabel} status={ddlStatus}>
          {ddl && (
            <div className="space-y-3">
              {ddl.map((proposal, i) => (
                <DDLRow key={i} proposal={proposal} />
              ))}
            </div>
          )}
        </Step>

        {/* ── 4. Validation ── */}
        <Step icon={<ShieldCheck size={15} />} label={validationLabel}
          status={validationStatus}>
          {validation && (
            <div className="space-y-1.5">
              {/* Show each check */}
              {(['SYNTAX', 'ALLOWLIST', 'SCHEMA_DIFF'] as const).map(stage => {
                const failed = !validation.passed && validation.failure_stage === stage
                const skippedStage = !validation.passed &&
                  validation.failure_stage !== null &&
                  ['SYNTAX', 'ALLOWLIST', 'SCHEMA_DIFF'].indexOf(stage) >
                  ['SYNTAX', 'ALLOWLIST', 'SCHEMA_DIFF'].indexOf(validation.failure_stage!)
                return (
                  <div key={stage} className="flex items-center gap-2 text-xs">
                    {skippedStage
                      ? <CircleDashed size={12} className="text-gray-700" />
                      : failed
                        ? <XCircle size={12} className="text-red-400" />
                        : <CheckCircle2 size={12} className="text-green-400" />
                    }
                    <span className={skippedStage ? 'text-gray-700' : failed ? 'text-red-400' : 'text-gray-400'}>
                      {stage}
                    </span>
                    {failed && validation.failure_reason && (
                      <span className="text-gray-500 italic">— {validation.failure_reason}</span>
                    )}
                  </div>
                )
              })}
            </div>
          )}
        </Step>

        {/* ── 5. Execution ── */}
        <Step icon={<Zap size={15} />} label={executionLabel} status={executionStatus}>
          {execution && (
            <div className="space-y-2">
              {execution.sql && (
                <div>
                  <p className="text-xs text-gray-500 mb-1">INSERT statement
                    {execution.bound_values_count !== null &&
                      <span className="text-gray-600"> ({execution.bound_values_count} bound columns)</span>}
                  </p>
                  <pre className="rounded bg-gray-950 border border-gray-800 px-3 py-2
                                  text-xs font-mono text-green-300 overflow-x-auto whitespace-pre-wrap">
                    {execution.sql}
                  </pre>
                </div>
              )}
              {execution.error && (
                <div className="rounded bg-red-950/30 border border-red-900 px-3 py-2 space-y-1">
                  <p className="text-xs font-medium text-red-400">{execution.error.message}</p>
                  {execution.error.pg_error_message && (
                    <p className="text-xs font-mono text-red-300/60">
                      {execution.error.pg_error_message}
                    </p>
                  )}
                </div>
              )}
            </div>
          )}
        </Step>

        {/* ── 6. Healing ── */}
        <Step icon={<HeartPulse size={15} />} label={healingLabel} status={healingStatus}>
          {healing && (
            <div className="space-y-2">
              <p className="text-xs text-gray-400">
                {healing.heal_attempts} retry attempt{healing.heal_attempts !== 1 ? 's' : ''} made.
              </p>
              {healing.last_heal_sql && (
                <div>
                  <p className="text-xs text-gray-500 mb-1">Last rewritten SQL</p>
                  <pre className="rounded bg-gray-950 border border-gray-800 px-3 py-2
                                  text-xs font-mono text-amber-300 overflow-x-auto whitespace-pre-wrap">
                    {healing.last_heal_sql}
                  </pre>
                </div>
              )}
            </div>
          )}
        </Step>

        {/* ── 7. Memory ── */}
        <Step icon={<MemoryStick size={15} />} label={memoryLabel}
          status={memoryStatus} isLast>
          {memory && (
            <p className="text-xs text-gray-500">
              {memory.memory_written
                ? 'Drift events, schema snapshot, and validated DDL written to pgvector.'
                : 'Memory write did not complete — check backend logs.'}
            </p>
          )}
        </Step>

      </ol>
    </div>
  )
}
