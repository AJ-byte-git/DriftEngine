// What each canvas node does, for the detail panel and the hover tooltips.
//
// The text describes the code in app/, not the design spec, where the two differ.
// `files` lists only files that exist (repo-relative). Update `status`, `files`
// and `note` when a planned component is built.

import type { NodeDetail } from '../types'

const WORKER: NodeDetail = {
  summary: 'Takes jobs from its Redis stream and runs the graph',
  responsibility:
    'Reads its own Redis stream, one job at a time, and runs the LangGraph pipeline. Jobs are assigned by a consistent hash of the target table. WORKER_COUNT sets how many workers run: Worker N stands for the rest.',
  files: ['app/workers/graph_worker.py', 'app/workers/worker_manager.py'],
  status: 'built',
}

export const NODE_DETAILS: Readonly<Record<string, NodeDetail>> = {
  'src-a': {
    summary: 'Flat {"table", "payload"} bodies on POST /ingest',
    responsibility:
      'Sends {"table", "payload"} bodies with an optional source_id. This is also the adapter for every source not listed in SOURCE_ADAPTERS.',
    files: ['app/ingestion/adapters/flat_json_adapter.py'],
    status: 'built',
  },
  'src-b': {
    summary: 'Envelope-style {"meta", "data"} bodies on POST /ingest',
    responsibility:
      'Sends {"meta": {"table"}, "data"} bodies with an optional source_id: meta.table is the target table and data is the payload. Other keys inside meta are ignored; any other top-level key gets 422. Used for sources set to nested_json in SOURCE_ADAPTERS.',
    files: ['app/ingestion/adapters/nested_json_adapter.py'],
    status: 'built',
  },
  'src-c': {
    summary: 'Typed key/value arrays on POST /ingest',
    responsibility:
      'Sends {"table", "fields": [{"key", "value", "type"}]} bodies with an optional source_id, and turns the fields into a plain payload. type is optional (string, integer, float, boolean); a value is converted only when that is exact, otherwise 422. Used for sources set to key_value in SOURCE_ADAPTERS.',
    files: ['app/ingestion/adapters/key_value_adapter.py'],
    status: 'built',
  },
  'source-router': {
    summary: 'Picks the source adapter and validates its output',
    responsibility:
      'Resolves source_id (X-Source-ID header, then the body, then "default"), runs that source’s adapter, and checks the table name and payload.',
    files: ['app/ingestion/source_router.py', 'app/ingestion/schema_normalizer.py'],
    status: 'built',
  },
  'rate-limiter': {
    summary: 'Fixed-window request limit per source',
    responsibility:
      'Checks two fixed windows per source_id in Redis (defaults: 100 per minute and 20 per 10 seconds). Over the limit it returns 429 with Retry-After. If Redis is down, the check is skipped, but the job cannot be enqueued, so the request gets 503.',
    files: ['app/gateway/rate_limiter.py'],
    status: 'built',
  },
  idempotency: {
    summary: 'Request replay and DDL deduplication',
    responsibility:
      'A repeated X-Idempotency-Key returns the same job instead of enqueuing another (422 if the body differs). Workers also reuse generated DDL for an identical drift event for one hour; type conflicts are never cached. If Redis is down, the key check is skipped, but the job cannot be enqueued, so the request gets 503.',
    files: ['app/gateway/idempotency.py'],
    status: 'built',
  },
  backpressure: {
    summary: 'Returns 503 when the queue is too deep',
    responsibility:
      'Counts queued, running and retry-waiting jobs across the workers and returns 503 with Retry-After when there are more than 500 (default). If Redis is down, the check is skipped, but the job cannot be enqueued, so the request still gets 503.',
    files: ['app/gateway/backpressure.py'],
    status: 'built',
  },
  'redis-stream': {
    summary: 'One job stream per worker',
    responsibility:
      'Holds ingestion jobs in one stream per worker (ingestion_jobs:worker-N), read by the drift-workers consumer group.',
    files: ['app/queue/streams.py'],
    status: 'built',
  },
  'worker-1': WORKER,
  'worker-2': WORKER,
  'worker-n': WORKER,
  'conn-guard': {
    summary: 'Checks that the primary database answers',
    responsibility:
      'Graph entry node. Runs SELECT 1 on the primary (2 second limit). If there is no answer, the graph ends with DB_UNAVAILABLE and writes nothing.',
    files: ['app/graph/nodes/connectivity_guard_node.py'],
    status: 'built',
    note: 'A worker re-queues a DB_UNAVAILABLE job after 30 seconds; after 3 attempts the job is marked CRASHED.',
  },
  inspector: {
    summary: 'Compares the payload with the live schema',
    responsibility:
      'Creates the table if it is missing, classifies each payload key (NO_DRIFT, NEW_SCALAR, NEW_NESTED, TYPE_WIDENING or TYPE_CONFLICT) and updates the column presence log.',
    files: ['app/graph/nodes/inspector_node.py'],
    status: 'built',
    note: 'Writes the columns it reads to Redis as schema_cache:{table}, kept for 30 seconds.',
  },
  semantic: {
    summary: 'Three-layer context for complex drift',
    responsibility:
      'Runs for NEW_NESTED or TYPE_CONFLICT drift. Gathers naming-convention types, similar past events from pgvector and cross-table hints. Without embeddings it continues with no retrieved examples.',
    files: ['app/graph/nodes/semantic_node.py'],
    status: 'built',
    note: 'Reads the Redis schema cache for its cross-table hints; on a miss it asks the primary.',
  },
  ddl: {
    summary: 'Proposes DDL for each drifting column',
    responsibility:
      'Uses fixed rules for new scalar columns and type widening, and an LLM (Groq, then Gemini) for nested values and type conflicts. If no LLM is available, the payload goes to the dead-letter queue.',
    files: ['app/graph/nodes/ddl_node.py'],
    status: 'built',
    note: 'The pipeline never executes a type conflict, and its payload goes to the dead-letter queue. A proposal that passes validation is recorded for review; one that fails is not. While one is waiting, or after one was rejected, the column gets no new proposal.',
  },
  validation: {
    summary: 'Syntax, allowlist and schema-diff gate',
    responsibility:
      'Checks every proposal for valid syntax, an allowed statement type and a safe schema change. The first failure skips execution and, except for a type conflict, ends the run as PENDING_REVIEW.',
    files: ['app/graph/nodes/validation_node.py'],
    status: 'built',
    note: 'The pipeline never executes a type conflict, and its payload goes to the dead-letter queue either way: a proposal that passes is recorded for review, one that fails is not.',
  },
  execution: {
    summary: 'Applies the DDL and inserts the row',
    responsibility:
      'Runs each DDL statement in a transaction, records it in schema_migration_log, then rebuilds the INSERT from the live schema and runs it. Errors go to healing.',
    files: ['app/graph/nodes/execution_node.py'],
    status: 'built',
    note: 'Invalidates the table’s schema cache after a DDL commit. The INSERT never reads the cache. A type-conflict proposal is not run here: it is recorded for review and the payload is dead-lettered.',
  },
  healing: {
    summary: 'Rewrites a failed INSERT and retries',
    responsibility:
      'Asks the LLM to rewrite a failed INSERT, using similar past failures, for up to 3 attempts. Unique and foreign-key violations, and exhausted retries, go to the dead-letter queue.',
    files: ['app/graph/nodes/healing_node.py', 'app/healing/loop.py'],
    status: 'built',
  },
  memory: {
    summary: 'Records the outcome in pgvector',
    responsibility:
      'Last graph node. Writes the outcome to vector_drift_memory and confident cross-table relationships to vector_semantic_graph. Write failures are logged, never raised.',
    files: ['app/graph/nodes/memory_node.py'],
    status: 'built',
  },
  'pg-primary': {
    summary: 'PostgreSQL with pgvector, write pool',
    responsibility:
      'Stores user tables, the migration log, the dead-letter queue and the vector memory. Graph nodes connect through the primary pool (2 to 10 connections).',
    files: ['app/db/connection.py'],
    status: 'built',
  },
  'read-pool': {
    summary: 'Read-only connection pool',
    responsibility:
      'A second pool (up to 20 connections) that rejects writes. It points at the primary unless REPLICA_POSTGRES_DSN is set.',
    files: ['app/db/connection.py'],
    status: 'partial',
    note: 'No API route reads through it yet; the CQRS read API is planned.',
  },
  'redis-store': {
    summary: 'Job streams, rate limits, keys, circuit state, schema cache',
    responsibility:
      'Holds the job streams and job progress, rate-limit counters, idempotency keys, circuit-breaker state and the schema cache. It is deliberately kept off the critical write path.',
    files: ['app/cache/__init__.py', 'app/cache/schema_cache.py'],
    status: 'built',
  },
  otel: {
    summary: 'Tracing, one span per graph node',
    responsibility:
      'Records one trace per ingest request: the API request, the enqueue, the job in the worker and a span for each graph node. The trace context travels in the stream entry. Spans are printed to stdout as JSON, without payload values.',
    files: ['app/observability/tracing.py', 'app/observability/nodes.py'],
    status: 'built',
  },
  prometheus: {
    summary: 'Golden-signal metrics',
    responsibility:
      'Scrapes GET /metrics on the API (requests, queue depth, circuit state) and the worker’s own endpoint on port 8001 (latency, drift, dead letters, LLM calls, healing).',
    files: ['app/observability/metrics.py', 'infra/prometheus/prometheus.yml'],
    status: 'built',
  },
  grafana: {
    summary: 'Metric dashboards',
    responsibility:
      'Charts the Prometheus metrics in one dashboard: ingestion health, schema drift and resilience.',
    files: [
      'infra/grafana/provisioning/dashboards/json/driftengine.json',
      'infra/grafana/provisioning/datasources/prometheus.yml',
    ],
    status: 'built',
  },
}
