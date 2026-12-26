import { useQuery } from '@tanstack/react-query'
import { api, apiErrorMessage, isNotFound } from '../api/client'
import type { JobRecord } from '../types'

const POLL_MS = 1500
const ERROR_RETRY_MS = 5000 // the API's own Retry-After on a 503

export interface JobPollError {
  kind: 'not_found' | 'unavailable'
  message: string
}

interface JobPoll {
  job: JobRecord | null // the last known state, kept through an outage
  error: JobPollError | null
}

export function isFinished(job: JobRecord): boolean {
  return job.status !== 'PENDING' && job.status !== 'RUNNING'
}

function nextPollIn(poll: JobPoll | undefined): number | false {
  if (!poll) return POLL_MS
  if (poll.error) return poll.error.kind === 'not_found' ? false : ERROR_RETRY_MS
  return poll.job && isFinished(poll.job) ? false : POLL_MS
}

/**
 * Follows one job through GET /jobs/{id} until it is finished or unknown.
 * PENDING is polled too: a DB_UNAVAILABLE retry puts a running job back there.
 * Any error except 404 is reported and retried for as long as the job is tracked.
 */
export function useJobPolling(jobId: string | null): JobPoll & { refetch: () => void } {
  const { data, refetch } = useQuery({
    queryKey: ['job', jobId],
    enabled: jobId !== null,
    // Errors are part of the data: react-query clears `error` at the start of every
    // refetch that has no data yet, which would make the message blink.
    queryFn: async ({ client, queryKey, signal }): Promise<JobPoll> => {
      try {
        return { job: await api.getJob(jobId ?? '', signal), error: null }
      } catch (err: unknown) {
        if (signal.aborted) throw err
        if (isNotFound(err)) {
          return { job: null, error: { kind: 'not_found', message: `Job not found: ${jobId}` } }
        }
        return {
          job: client.getQueryData<JobPoll>(queryKey)?.job ?? null,
          error: { kind: 'unavailable', message: apiErrorMessage(err) },
        }
      }
    },
    refetchInterval: (query) => nextPollIn(query.state.data),
    networkMode: 'always', // the API is on localhost; being offline does not matter
    gcTime: 0, // tracking a job again starts from a fresh response
  })

  return { job: data?.job ?? null, error: data?.error ?? null, refetch: () => void refetch() }
}
