// Turns one GET /jobs/{id} response into the state of the Pipeline canvas.
//
// Everything is derived from the response alone: fast nodes start and finish
// between two polls, so there is no "previous" canvas state to advance from.

import type { JobRecord, NodeVisualState } from '../types'
import { PIPELINE_EDGES, PIPELINE_NODES } from './pipeline-layout'

/** settings.job_max_attempts in app/config.py; the API does not return it. */
const JOB_MAX_ATTEMPTS = 3

const GATEWAY_NODE_IDS = ['source-router', 'rate-limiter', 'idempotency', 'backpressure']
const QUEUE_NODE_ID = 'redis-stream'
const REQUEUE_EDGE_ID = 'conn-guard__redis-stream'

const NODE_LABELS = new Map(PIPELINE_NODES.map((n) => [n.id, n.data.label]))
const EDGE_IDS = new Set(PIPELINE_EDGES.map((e) => e.id))

export interface JobView {
  nodeStates: ReadonlyMap<string, NodeVisualState>
  activeEdgeIds: string[]
  /** Where the job is, or where it ended: the camera and the panel follow it. */
  focusNodeId: string
  healingCount: number
}

/** Backend node name → canvas node id. */
function graphNodeId(name: string): string {
  return name === 'connectivity_guard' ? 'conn-guard' : name
}

/** The canvas shows three workers, numbered from 1; the backend counts from 0. */
function workerNodeId(workerId: string): string {
  if (workerId === 'worker-0') return 'worker-1'
  if (workerId === 'worker-1') return 'worker-2'
  return 'worker-n'
}

function outcomeState(job: JobRecord): NodeVisualState {
  if (job.status === 'SUCCESS') return 'success'
  return job.terminal_status === 'PENDING_REVIEW' ? 'warning' : 'error'
}

export function deriveJobView(job: JobRecord): JobView {
  const running = job.status === 'RUNNING'
  const pending = job.status === 'PENDING'
  const runs = job.nodes
    .map((run) => ({ id: graphNodeId(run.node), failed: run.status === 'error' }))
    .filter((run) => NODE_LABELS.has(run.id)) // a node this canvas does not know

  // The way the job took so far; the last item is where it is now.
  const path = [...GATEWAY_NODE_IDS, QUEUE_NODE_ID]
  if (!pending && job.worker_id !== null) path.push(workerNodeId(job.worker_id))
  if (!pending) path.push(...runs.map((run) => run.id))
  const current = running && job.current_node !== null ? graphNodeId(job.current_node) : null
  if (current !== null && NODE_LABELS.has(current) && path[path.length - 1] !== current) {
    path.push(current)
  }
  const focusNodeId = path[path.length - 1]

  const nodeStates = new Map<string, NodeVisualState>(path.map((id) => [id, 'visited']))
  for (const run of runs) if (run.failed) nodeStates.set(run.id, 'error')
  if (pending) nodeStates.set(focusNodeId, 'active')
  else if (!running) nodeStates.set(focusNodeId, outcomeState(job))
  else if (nodeStates.get(focusNodeId) !== 'error') nodeStates.set(focusNodeId, 'active')

  const activeEdgeIds: string[] = []
  if (pending && (job.attempt ?? 1) > 1) {
    activeEdgeIds.push(REQUEUE_EDGE_ID)
  } else if (pending || running) {
    // The edge the job came in on. healing → healing has none, so look further back.
    const previous = path.filter((id) => id !== focusNodeId).pop()
    const edgeId = `${previous}__${focusNodeId}`
    if (EDGE_IDS.has(edgeId)) activeEdgeIds.push(edgeId)
  }

  return {
    nodeStates,
    activeEdgeIds,
    focusNodeId,
    healingCount: runs.filter((run) => run.id === 'healing').length,
  }
}

/** One line for the controls bar. */
export function describeJob(job: JobRecord, view: JobView): string {
  const attempt = job.attempt ?? 1
  const ofMax = `attempt ${attempt} of ${JOB_MAX_ATTEMPTS}`
  const place = NODE_LABELS.get(view.focusNodeId) ?? view.focusNodeId

  switch (job.status) {
    case 'PENDING':
      return attempt > 1 ? `Database unavailable · retrying (${ofMax})` : 'Queued, waiting for a worker'
    case 'RUNNING':
      return `Running · ${place}${attempt > 1 ? ` · ${ofMax}` : ''}`
    default: {
      const outcome = [job.status, job.terminal_status].filter((s, i, all) => s && all.indexOf(s) === i)
      // Without its Redis keys a job has no node list, only the table row.
      const where = job.nodes.length > 0 ? `ended at ${place}` : 'no node history'
      return `${outcome.join(' · ')} · ${where}`
    }
  }
}
