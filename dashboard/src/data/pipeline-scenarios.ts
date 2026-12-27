// The three simulations played on the Pipeline canvas. Nothing here calls the
// API: the steps and their notes are fixed examples.
//
// Numbering follows dashboard-spec.md §7.E: Step 0 is the source node. The notes
// describe the code in app/, not the spec, where the two differ.

import type { Scenario, ScenarioStep } from '../types'
import { PIPELINE_EDGES, PIPELINE_NODES } from './pipeline-layout'

/** An active step. Edge ids are `source__target` (pipeline-layout.ts). */
function step(
  label: string,
  activeNodeIds: string[],
  activeEdgeIds: string[],
  detailNote: string,
): ScenarioStep {
  return { label, activeNodeIds, activeEdgeIds, detailNote }
}

// ── Steps shared by the scenarios ───────────────────────────────────────────

const ROUTER = step(
  'Source Router + Schema Normalizer',
  ['source-router'],
  ['source-router__rate-limiter'],
  'Source Router resolves source_id and selects its adapter (flat_json unless SOURCE_ADAPTERS says otherwise). Schema Normalizer validates target_table and payload presence.',
)

const RATE_LIMITER = step(
  'Rate Limiter',
  ['rate-limiter'],
  ['rate-limiter__idempotency'],
  'Two fixed windows per source_id. Defaults: 100 requests per minute and 20 per 10 seconds. Current: within limit.',
)

const IDEMPOTENCY = step(
  'Idempotency Check',
  ['idempotency'],
  ['idempotency__backpressure'],
  'Request dedup via the X-Idempotency-Key header, when the client sends one. Result: no duplicate — proceed. The DDL dedup key, SHA-256 of source_id + target_table + drift_fingerprint, is checked later, by ddl.',
)

const BACKPRESSURE = step(
  'Backpressure Guard → 202 Accepted',
  ['backpressure'],
  ['backpressure__redis-stream'],
  'Queue depth check (queued, running and retry-waiting jobs): not above MAX_QUEUE_DEPTH (500). The job is enqueued. 202 Accepted. job_id returned to caller.',
)

const GATEWAY = [ROUTER, RATE_LIMITER, IDEMPOTENCY, BACKPRESSURE]

/** Redis Stream → worker → connectivity_guard, for the worker the table hashes to. */
function queueSteps(workerId: 'worker-1' | 'worker-n', name: 'Worker 1' | 'Worker N'): ScenarioStep[] {
  return [
    step(
      'Redis Stream: ingestion_jobs',
      ['redis-stream'],
      [`redis-stream__${workerId}`],
      `One stream per worker (ingestion_jobs:worker-N). Consumer group: drift-workers. A hash of target_table picks ${name}.`,
    ),
    step(
      `${name} claims job`,
      [workerId],
      [`${workerId}__conn-guard`],
      `${name} claims the job via XREADGROUP. Initializes GraphState. Sets job_id, source_id, db_reachable: false (pre-check).`,
    ),
    step(
      'connectivity_guard',
      ['conn-guard'],
      ['conn-guard__inspector'],
      'SELECT 1 against primary pool. Timeout: 2 s. Result: reachable. Sets db_reachable: True. Continues to inspector.',
    ),
  ]
}

/** execution, with the two stores it writes to. */
function executionStep(ddl: string): ScenarioStep {
  return step(
    'execution',
    ['execution', 'pg-primary', 'redis-store'],
    ['execution__memory', 'execution__pg-primary', 'execution__redis-store'],
    `DDL: ${ddl} executed in a transaction and recorded in schema_migration_log. Schema cache invalidated in Redis. INSERT built with explicit column mapping. Re-queries information_schema live (no cache). INSERT executed. terminal_status: SUCCESS.`,
  )
}

function memoryStep(detailNote: string): ScenarioStep {
  return step('memory', ['memory', 'pg-primary'], ['memory__pg-primary'], detailNote)
}

// ── Scenarios ───────────────────────────────────────────────────────────────

/** A new scalar column: rule-based DDL, no semantic layer. */
export const FLAT_JSON_STEPS: ScenarioStep[] = [
  step(
    'Source A ingests payload',
    ['src-a'],
    ['src-a__source-router'],
    'Source A — flat {"table", "payload"} body with one key the table does not have yet: discount_code.',
  ),
  ...GATEWAY,
  ...queueSteps('worker-1', 'Worker 1'),
  step(
    'inspector',
    ['inspector'],
    ['inspector__ddl'],
    'Queries information_schema.columns. discount_code is a new scalar key → NEW_SCALAR. Only scalar drift, so routes to ddl and skips semantic.',
  ),
  step(
    'ddl',
    ['ddl'],
    ['ddl__validation'],
    'DDL dedup cache: miss. Rule-based path, no LLM. Naming rule *_code → TEXT. Proposal: ALTER TABLE target ADD COLUMN discount_code TEXT. llm_generated: false.',
  ),
  step(
    'validation',
    ['validation'],
    ['validation__execution'],
    'Stage 1 SYNTAX: pglast AST parse — OK. Stage 2 ALLOWLIST: ADD COLUMN permitted — OK. Stage 3 SCHEMA_DIFF: information_schema confirms column does not yet exist — OK. passed: True. Routes to execution.',
  ),
  executionStep('ALTER TABLE target ADD COLUMN discount_code TEXT'),
  memoryStep(
    'Writes to vector_drift_memory: DRIFT_EVENT (NEW_SCALAR), SCHEMA_SNAPSHOT, VALIDATED_DDL (ADDITIVE_SCALAR). memory_written: True.',
  ),
]

/** dashboard-spec.md §7.E: a new nested object, semantic layer and LLM. */
export const NESTED_JSON_STEPS: ScenarioStep[] = [
  step(
    'Source B ingests payload',
    ['src-b'],
    ['src-b__source-router'],
    'Source B — nested JSON: a flat {"table", "payload"} body with a nested metadata object, read by the flat_json adapter. The nested_json envelope adapter is a stub: a source configured for it gets HTTP 501.',
  ),
  ...GATEWAY,
  ...queueSteps('worker-n', 'Worker N'),
  step(
    'inspector',
    ['inspector'],
    ['inspector__semantic'],
    'Queries information_schema.columns. Finds metadata is a new nested object → NEW_NESTED. DriftReport: 1 NEW_NESTED item. Routes to semantic (not ddl directly — nested requires semantic layer).',
  ),
  step(
    'semantic',
    ['semantic'],
    ['semantic__ddl'],
    'Layer 1: no naming rule matches metadata (the *_meta rule needs the underscore), so no override. Layer 2: pgvector RAG retrieves up to 5 similar past records. Layer 3: cross-table graph check (no matching FK hints). SemanticContext assembled.',
  ),
  step(
    'ddl',
    ['ddl'],
    ['ddl__validation'],
    'DDL dedup cache: miss. LLM path invoked (NEW_NESTED). Groq qwen/qwen3.8-27b called with RAG examples injected; Gemini is the fallback. Circuit breaker: CLOSED. Proposal: ALTER TABLE target ADD COLUMN metadata JSONB. llm_generated: true.',
  ),
  step(
    'validation',
    ['validation'],
    ['validation__execution'],
    'Stage 1 SYNTAX: pglast AST parse — OK. Stage 2 ALLOWLIST: ADD COLUMN permitted — OK. Stage 3 SCHEMA_DIFF: information_schema confirms column does not yet exist — OK. passed: True. Routes to execution.',
  ),
  executionStep('ALTER TABLE target ADD COLUMN metadata JSONB'),
  memoryStep(
    'Writes to vector_drift_memory: DRIFT_EVENT (NEW_NESTED), SCHEMA_SNAPSHOT, VALIDATED_DDL (JSONB_FALLBACK). memory_written: True.',
  ),
]

/** A type conflict: the proposal is held for review and the payload dead-lettered. */
export const TYPE_CONFLICT_STEPS: ScenarioStep[] = [
  step(
    'Source A ingests payload',
    ['src-a'],
    ['src-a__source-router'],
    'Source A — flat {"table", "payload"} body where amount is the string "12 USD", but the column is bigint.',
  ),
  ...GATEWAY,
  ...queueSteps('worker-1', 'Worker 1'),
  step(
    'inspector',
    ['inspector'],
    ['inspector__semantic'],
    'Queries information_schema.columns. amount is bigint in the table and TEXT in the payload, with no safe widening → TYPE_CONFLICT. Routes to semantic.',
  ),
  step(
    'semantic',
    ['semantic'],
    ['semantic__ddl'],
    'Layer 1 naming rules apply only to new columns. Layer 2: pgvector RAG retrieves similar past records. Layer 3: cross-table graph check. SemanticContext assembled.',
  ),
  step(
    'ddl',
    ['ddl'],
    ['ddl__validation'],
    'TYPE_CONFLICT never uses the DDL dedup cache. No proposal for amount is waiting or was rejected, so the LLM is asked (Groq, then Gemini). Example proposal: ALTER TABLE target ALTER COLUMN amount TYPE TEXT. llm_generated: true, requires_human_review: true.',
  ),
  step(
    'validation',
    ['validation'],
    ['validation__execution'],
    'Stage 1 SYNTAX: pglast AST parse — OK. Stage 2 ALLOWLIST: a type conflict may only propose ALTER COLUMN TYPE — OK. Stage 3 SCHEMA_DIFF: amount is still bigint, and TEXT holds every bigint exactly — OK. passed: True. Routes to execution.',
  ),
  step(
    'execution (held for review)',
    ['execution', 'pg-primary'],
    ['execution__memory', 'execution__pg-primary'],
    'The proposal needs a human, so nothing is executed: no DDL and no INSERT. It is recorded in schema_migration_log as PENDING_REVIEW, and the payload goes to the dead-letter queue as TYPE_CONFLICT. terminal_status: DLQ. Routes to memory.',
  ),
  memoryStep(
    'Writes to vector_drift_memory: DLQ_RECORD and DRIFT_EVENT with outcome DLQ. The table is unchanged and the proposal waits in the Review Queue. memory_written: True.',
  ),
]

export const SCENARIO_STEPS: Readonly<Record<Scenario, ScenarioStep[]>> = {
  flat_json: FLAT_JSON_STEPS,
  nested_json: NESTED_JSON_STEPS,
  type_conflict: TYPE_CONFLICT_STEPS,
}

/** The nodes that show the result once a scenario has completed. */
export const SCENARIO_OUTCOMES: Readonly<
  Record<Scenario, { successNodeId?: string; errorNodeId?: string }>
> = {
  flat_json: { successNodeId: 'memory' },
  nested_json: { successNodeId: 'memory' },
  // Red on the last node, as when a tracked job ends in DLQ (pipeline-tracking.ts).
  type_conflict: { errorNodeId: 'memory' },
}

// A mistyped id would only show up as a step that lights nothing, so fail loudly.
const NODE_IDS = new Set(PIPELINE_NODES.map((n) => n.id))
const EDGE_IDS = new Set(PIPELINE_EDGES.map((e) => e.id))

for (const s of Object.values(SCENARIO_STEPS).flat()) {
  const unknown = [
    ...s.activeNodeIds.filter((id) => !NODE_IDS.has(id)),
    ...s.activeEdgeIds.filter((id) => !EDGE_IDS.has(id)),
  ]
  if (unknown.length > 0) {
    throw new Error(`pipeline-scenarios.ts: unknown id in step "${s.label}": ${unknown.join(', ')}`)
  }
}
