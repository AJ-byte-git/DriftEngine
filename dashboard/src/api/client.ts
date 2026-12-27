import axios from 'axios'
import type {
  AnalysisFull,
  AnalysisHistoryResponse,
  AnalysisRequest,
  DatabaseList,
  HealthStatus,
  IngestAccepted,
  IngestResponse,
  JobList,
  JobRecord,
  JobStatusFilter,
  Stats,
  TableHistory,
  TableList,
  TableSample,
  TableSchema,
} from '../types'

// Single Axios instance — all API calls go through here
const http = axios.create({
  baseURL: 'http://localhost:8000',
  timeout: 120_000,  // 2 min — LLM calls (TYPE_CONFLICT, NEW_NESTED) can take 30–60s
})

// A job lookup is a quick read, repeated by the poller: a hung one must not block it.
const JOB_TIMEOUT_MS = 10_000
// The API gives up on a read with a 503 after about 12 s; wait long enough to get it.
const JOB_LIST_TIMEOUT_MS = 15_000

// An ingest body is sent exactly as written. Re-serialising it would drop duplicate
// keys and round large integers before the API saw them, and axios trims a JSON
// string unless its transform is replaced.
const RAW_JSON = {
  headers: { 'Content-Type': 'application/json' },
  transformRequest: [(body: string) => body],
}

export function isNotFound(err: unknown): boolean {
  return axios.isAxiosError(err) && err.response?.status === 404
}

/** The API's `detail` for a 409: the action was refused, and this says why. */
export function conflictDetail(err: unknown): string | null {
  if (!axios.isAxiosError<{ detail?: unknown }>(err) || err.response?.status !== 409) return null
  const detail = err.response.data?.detail
  return typeof detail === 'string' && detail ? detail : null
}

/** One line for the user: the API's own `detail` when it sent one. */
export function apiErrorMessage(err: unknown): string {
  if (!axios.isAxiosError<{ detail?: unknown }>(err)) {
    return err instanceof Error ? err.message : 'Request failed.'
  }
  if (!err.response) {
    return err.code === 'ECONNABORTED' ? 'The API did not answer in time.' : 'Cannot reach the API.'
  }
  const detail = err.response.data?.detail
  const text = typeof detail === 'string' && detail ? detail : 'Request failed.'
  return `${text} (HTTP ${err.response.status})`
}

// ── Dashboard endpoints ───────────────────────────────────────────────────────

export const api = {
  /** GET /dashboard/health */
  health: async (): Promise<HealthStatus> => {
    const res = await http.get<HealthStatus>('/dashboard/health')
    return res.data
  },

  /** GET /dashboard/stats */
  stats: async (): Promise<Stats> => {
    const res = await http.get<Stats>('/dashboard/stats')
    return res.data
  },

  /** GET /dashboard/databases */
  databases: async (): Promise<DatabaseList> => {
    const res = await http.get<DatabaseList>('/dashboard/databases')
    return res.data
  },

  /** GET /dashboard/databases/{db}/tables */
  tables: async (db: string): Promise<TableList> => {
    const res = await http.get<TableList>(`/dashboard/databases/${encodeURIComponent(db)}/tables`)
    return res.data
  },

  /** GET /dashboard/databases/{db}/tables/{table}/schema */
  schema: async (db: string, table: string): Promise<TableSchema> => {
    const res = await http.get<TableSchema>(
      `/dashboard/databases/${encodeURIComponent(db)}/tables/${encodeURIComponent(table)}/schema`,
    )
    return res.data
  },

  /** GET /dashboard/databases/{db}/tables/{table}/sample */
  sample: async (db: string, table: string): Promise<TableSample> => {
    const res = await http.get<TableSample>(
      `/dashboard/databases/${encodeURIComponent(db)}/tables/${encodeURIComponent(table)}/sample`,
    )
    return res.data
  },

  /** GET /dashboard/databases/{db}/tables/{table}/history */
  history: async (db: string, table: string): Promise<TableHistory> => {
    const res = await http.get<TableHistory>(
      `/dashboard/databases/${encodeURIComponent(db)}/tables/${encodeURIComponent(table)}/history`,
    )
    return res.data
  },

  /** POST /dashboard/analysis */
  runAnalysis: async (req: AnalysisRequest): Promise<AnalysisFull> => {
    const res = await http.post<AnalysisFull>('/dashboard/analysis', req)
    return res.data
  },

  /** GET /dashboard/analysis/history */
  analysisHistory: async (): Promise<AnalysisHistoryResponse> => {
    const res = await http.get<AnalysisHistoryResponse>('/dashboard/analysis/history')
    return res.data
  },

  /** GET /dashboard/analysis/{id} */
  analysisById: async (id: number): Promise<AnalysisFull> => {
    const res = await http.get<AnalysisFull>(`/dashboard/analysis/${id}`)
    return res.data
  },

  /** POST /ingest/sync — waits for the job; POST /ingest only returns 202 + job_id */
  ingest: async (body: string): Promise<IngestResponse> => {
    const res = await http.post<IngestResponse>('/ingest/sync', body, RAW_JSON)
    return res.data
  },

  /** POST /ingest — enqueues and returns at once; follow the job with getJob */
  enqueue: async (body: string): Promise<IngestAccepted> => {
    const res = await http.post<IngestAccepted>('/ingest', body, RAW_JSON)
    return res.data
  },

  /** GET /jobs, newest first. The API has no status=ALL: the parameter is left out. */
  listJobs: async (
    filter: JobStatusFilter,
    page: { limit: number; offset?: number },
    signal?: AbortSignal,
  ): Promise<JobList> => {
    const res = await http.get<JobList>('/jobs', {
      params: {
        status: filter === 'ALL' ? undefined : filter,
        limit: page.limit,
        offset: page.offset || undefined,
      },
      signal,
      timeout: JOB_LIST_TIMEOUT_MS,
    })
    return res.data
  },

  /** GET /jobs/{job_id} */
  getJob: async (jobId: string, signal?: AbortSignal): Promise<JobRecord> => {
    const res = await http.get<JobRecord>(`/jobs/${encodeURIComponent(jobId)}`, {
      signal,
      timeout: JOB_TIMEOUT_MS,
    })
    return res.data
  },
}

// ── Review Queue endpoints ────────────────────────────────────────────────────

import type {
  ReviewPendingResponse,
  MigrationReviewRequest,
  MigrationReviewResponse,
  DLQResolveRequest,
  DLQResolveResponse,
} from '../types'

export const reviewApi = {
  /** GET /dashboard/review/pending */
  pending: async (): Promise<ReviewPendingResponse> => {
    const res = await http.get<ReviewPendingResponse>('/dashboard/review/pending')
    return res.data
  },

  /** PATCH /dashboard/migration/{id}/review */
  reviewMigration: async (
    id: number,
    body: MigrationReviewRequest,
  ): Promise<MigrationReviewResponse> => {
    const res = await http.patch<MigrationReviewResponse>(
      `/dashboard/migration/${id}/review`,
      body,
    )
    return res.data
  },

  /** PATCH /dashboard/dlq/{id}/resolve */
  resolveDLQ: async (
    id: number,
    body: DLQResolveRequest,
  ): Promise<DLQResolveResponse> => {
    const res = await http.patch<DLQResolveResponse>(
      `/dashboard/dlq/${id}/resolve`,
      body,
    )
    return res.data
  },
}
