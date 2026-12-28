// ── Health ────────────────────────────────────────────────────────────────────

export interface HealthStatus {
  api: 'ok' | 'error'
  database: 'ok' | 'error'
  checked_at: string
  error?: string
}

// ── Stats ─────────────────────────────────────────────────────────────────────

export interface Stats {
  total_tables: number
  total_migrations: number
  pending_review_count: number
  dlq_count: number
  vector_memory_count: number
  semantic_graph_entries: number
  stale_column_candidates: number
}

// ── Databases / Tables ────────────────────────────────────────────────────────

export interface DatabaseList {
  databases: string[]
}

export interface TableList {
  database: string
  tables: string[]
}

// ── Schema ────────────────────────────────────────────────────────────────────

export interface Column {
  name: string
  type: string
  nullable: boolean
  default: string | null
}

export interface TableSchema {
  database: string
  table: string
  columns: Column[]
  row_count: number
}

// ── Sample Data ───────────────────────────────────────────────────────────────

export interface TableSample {
  database: string
  table: string
  rows: Record<string, unknown>[]
}

// ── Migration History ─────────────────────────────────────────────────────────

export interface MigrationEntry {
  id: number
  applied_at: string
  ddl_statement: string
  drift_type: string
  llm_generated: boolean
  semantic_note: string | null
  status: string
  reviewed_by: string | null
}

export interface TableHistory {
  database: string
  table: string
  history: MigrationEntry[]
}

// ── Analysis ──────────────────────────────────────────────────────────────────

export interface AnalysisRequest {
  databases_in_context: string[]
  tables_in_context: string[]
}

export interface AnalysisSummary {
  id: number
  triggered_at: string
  databases_in_context: string[]
  tables_in_context: string[]
  summary: string
}

export interface AnalysisFull extends AnalysisSummary {
  full_response: string
  input_context: Record<string, unknown>
}

export interface AnalysisHistoryResponse {
  analyses: AnalysisSummary[]
}

// ── Ingest ────────────────────────────────────────────────────────────────────

// ── Execution Trace types ─────────────────────────────────────────────────────

export interface TraceDriftItem {
  column_name: string
  drift_type: 'NO_DRIFT' | 'NEW_SCALAR' | 'NEW_NESTED' | 'TYPE_WIDENING' | 'TYPE_CONFLICT'
  inferred_pg_type: string | null
  existing_pg_type: string | null
  value_sample: string | null
}

export interface TraceInspector {
  target_table: string
  has_drift: boolean
  drift_items: TraceDriftItem[]
}

export interface TraceRAGExample {
  content: string
  record_type: string
  similarity_score: number
}

export interface TraceGraphHint {
  source_table: string
  source_column: string
  related_table: string
  related_column: string
  relationship_type: string
  confidence: number
}

export interface TraceSemantic {
  layer1_overrides: Record<string, string>
  rag_examples_count: number
  rag_examples: TraceRAGExample[]
  graph_hints_count: number
  graph_hints: TraceGraphHint[]
  embedding_model_used: string
}

export interface TraceDDLProposal {
  column_name: string
  ddl_statement: string
  drift_type_label: string
  llm_generated: boolean
  requires_human_review: boolean
  rag_context_used: Record<string, unknown>[]
}

export interface TraceValidation {
  passed: boolean
  failure_reason: string | null
  failure_stage: 'SYNTAX' | 'ALLOWLIST' | 'SCHEMA_DIFF' | null
}

export interface TraceExecutionError {
  message: string
  pg_error_message: string | null
}

export interface TraceExecution {
  sql: string | null
  bound_values_count: number | null
  error: TraceExecutionError | null
}

export interface TraceHealing {
  heal_attempts: number
  last_heal_sql: string | null
}

export interface TraceMemory {
  memory_written: boolean
}

export interface IngestResponse {
  status: string
  table: string
  terminal_status: string | null
  terminal_reason: string | null
  trace_inspector: TraceInspector | null
  trace_semantic: TraceSemantic | null
  trace_ddl: TraceDDLProposal[] | null
  trace_validation: TraceValidation | null
  trace_execution: TraceExecution | null
  trace_healing: TraceHealing | null
  trace_memory: TraceMemory | null
}

// ── Jobs (app/routers/jobs_api.py) ───────────────────────────────────────────

export type JobStatus = 'PENDING' | 'RUNNING' | 'SUCCESS' | 'FAILED' | 'CRASHED'
export type TerminalStatus = 'SUCCESS' | 'DLQ' | 'PENDING_REVIEW' | 'DB_UNAVAILABLE'

/** One node execution. `healing` appears once per retry. */
export interface JobNode {
  node: string // the graph's own name, e.g. connectivity_guard
  status: 'running' | 'done' | 'error'
  started_at: string
  completed_at: string | null
}

export interface JobRecord {
  id: string
  source_id: string
  target_table: string
  status: JobStatus
  terminal_status: TerminalStatus | null
  terminal_reason: string | null
  enqueued_at: string
  started_at: string | null // of the latest attempt
  completed_at: string | null
  worker_id: string | null
  attempt: number | null // above 1 after DB_UNAVAILABLE; null once Redis forgot the job
  max_attempts: number // CRASHED once this many attempts failed
  current_node: string | null // only while RUNNING
  nodes: JobNode[] // in execution order; empty once Redis forgot the job
  result: IngestResponse | null // null in a list, and until the job is finished
}

/**
 * GET /jobs (app/routers/read_api.py). Its items come from the database, so their
 * `attempt`, `current_node` and `result` are null and `nodes` is empty.
 */
export interface JobList {
  jobs: JobRecord[] // newest first
  total: number // every job matching the filters
  limit: number
  offset: number
}

export type JobStatusFilter = 'ALL' | JobStatus

/** 202 body of POST /ingest. */
export interface IngestAccepted {
  job_id: string
  status: JobStatus
}

// ── Review Queue ──────────────────────────────────────────────────────────────

export interface PendingMigration {
  id: number
  applied_at: string
  table_name: string
  ddl_statement: string
  drift_type: string
  llm_generated: boolean
  semantic_note: string | null
  status: string
  reviewed_by: string | null
  rag_context_used: Record<string, unknown>[] | null
  column_name?: string | null // set: the change has not run, and approving runs it
  approvable?: boolean // false: it can only be rejected; a missing field means true
}

export interface UnresolvedDLQ {
  id: number
  failed_at: string
  target_table: string
  raw_payload: Record<string, unknown>
  failure_reason: string
  pg_error_message: string | null
  pg_traceback: string | null
  retry_count: number
  last_attempted_sql: string | null
  rag_context_used: Record<string, unknown>[] | null
  resolved: boolean
}

export interface ReviewPendingResponse {
  pending_migrations: PendingMigration[]
  unresolved_dlq: UnresolvedDLQ[]
}

export interface MigrationReviewRequest {
  action: 'approve' | 'reject'
  reviewer_name: string
}

export interface MigrationReviewResponse {
  id: number
  status: string
  reviewed_by: string
  executed: boolean // true: this review ran the DDL
}

export interface DLQResolveRequest {
  reviewer_name: string
}

export interface DLQResolveResponse {
  id: number
  resolved: boolean
}

// ── Pipeline canvas (Dashboard Phase 2) ─────────────────────────────────────

export type NodeLayer =
  | 'ingestion'
  | 'gateway'
  | 'queue'
  | 'graph'
  | 'storage'
  | 'observability'

export type NodeVisualState = 'idle' | 'active' | 'visited' | 'error' | 'success' | 'warning'

/**
 * Extra (invisible) handle ids on every canvas node. The default handles —
 * target on the Left, source on the Right — have no id. These four are for
 * edges that leave/enter from above or below: lane edges and routes that must
 * bypass nodes (agent doc §3.3).
 */
export type TargetHandleId = 't-top' | 't-bottom'
export type SourceHandleId = 's-top' | 's-bottom'

export interface CanvasNodeData extends Record<string, unknown> {
  label: string
  sublabel: string
  icon: string // Lucide icon name, looked up at render time
  layer: NodeLayer
  visualState?: NodeVisualState
  selected?: boolean // cyan border, on top of whatever visualState shows
  tooltip?: string // native title text shown on hover
  badge?: string // small counter on the top-right corner, e.g. '×2'
  // populated during realtime polling or simulation:
  activeEdgeColor?: string
}

export interface FlowEdgeData extends Record<string, unknown> {
  color: string // a --c-edge-* CSS variable reference, e.g. 'var(--c-edge-payload)'
  label?: string
  active?: boolean // true = fast animation at full opacity
  paused?: boolean // freezes the dashes of an active edge
  sourceLabel?: string // node names, for the edge popup
  targetLabel?: string
  colorToken?: string // the token name, e.g. 'payload' — for debug only
}

// ── Pipeline canvas: selection, detail panel, controls (Dashboard Phase 3) ──

export type PlaybackStatus = 'idle' | 'playing' | 'paused' | 'complete'

export type Scenario = 'flat_json' | 'nested_json' | 'type_conflict'

/** One step of a simulation (data/pipeline-scenarios.ts). */
export interface ScenarioStep {
  label: string // shown in the controls bar: "Step N of M · label"
  activeNodeIds: string[] // the first is the node the panel and the camera follow
  activeEdgeIds: string[]
  detailNote: string // shown in the detail panel
}

/** How much of a canvas component exists in app/. */
export type BuildStatus = 'built' | 'partial' | 'planned'

export interface NodeDetail {
  summary: string // one line, for the tooltip
  responsibility: string
  files: string[] // repo-relative; empty when nothing exists yet
  status: BuildStatus
  note?: string // what is missing, or where the canvas runs ahead of the code
}
