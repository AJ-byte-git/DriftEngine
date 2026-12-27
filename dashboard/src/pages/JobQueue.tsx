import { keepPreviousData, useQuery } from '@tanstack/react-query'
import { useCallback, useEffect, useRef, useState } from 'react'
import type { JSX } from 'react'
import { api, apiErrorMessage } from '../api/client'
import JobDetailDrawer from '../components/jobs/JobDetailDrawer'
import JobTable from '../components/jobs/JobTable'
import RefreshButton from '../components/RefreshButton'
import { isFinished } from '../hooks/useJobPolling'
import type { JobRecord, JobStatusFilter } from '../types'

const PAGE_SIZE = 50
const REFRESH_MS = 5000
const FILTERS: readonly JobStatusFilter[] = [
  'ALL',
  'PENDING',
  'RUNNING',
  'SUCCESS',
  'FAILED',
  'CRASHED',
]

function isFilter(value: string): value is JobStatusFilter {
  return (FILTERS as readonly string[]).includes(value)
}

const PAGE_BUTTON =
  'rounded-md border border-[var(--c-border)] bg-[var(--c-bg-elevated)] px-3 py-1.5 text-[var(--c-text-primary)] enabled:hover:bg-[var(--c-bg-node-active)] disabled:cursor-not-allowed disabled:opacity-40'

export default function JobQueue(): JSX.Element {
  const [filter, setFilter] = useState<JobStatusFilter>('ALL')
  const [offset, setOffset] = useState(0)
  const [selected, setSelected] = useState<JobRecord | null>(null)
  const [openRequest, setOpenRequest] = useState(0) // bumped by each row click
  const filterRef = useRef<HTMLSelectElement>(null)
  const [refreshing, setRefreshing] = useState(false) // by the button, not the timer

  const { data, error, isPlaceholderData, refetch } = useQuery({
    queryKey: ['jobs', 'list', filter, offset],
    queryFn: ({ signal }) => api.listJobs(filter, { limit: PAGE_SIZE, offset }, signal),
    placeholderData: keepPreviousData, // the last page stays while the next one loads
    refetchInterval: (query) =>
      query.state.data?.jobs.some((job) => !isFinished(job)) ? REFRESH_MS : false,
    networkMode: 'always', // the API is on localhost; being offline does not matter
  })

  // A page can empty under a filter, e.g. RUNNING jobs finishing: go back to the last one.
  useEffect(() => {
    if (!data || isPlaceholderData || offset === 0 || data.jobs.length > 0) return
    setOffset(Math.max(0, Math.ceil(data.total / PAGE_SIZE) - 1) * PAGE_SIZE)
  }, [data, isPlaceholderData, offset])

  const refresh = async (): Promise<void> => {
    setRefreshing(true)
    try {
      await refetch()
    } finally {
      setRefreshing(false)
    }
  }

  const closeDrawer = useCallback(() => setSelected(null), [])
  const openDrawer = (job: JobRecord): void => {
    setSelected(job)
    setOpenRequest((count) => count + 1)
  }
  const returnFocus = useCallback(
    (jobId: string | undefined): HTMLElement | null =>
      document.querySelector<HTMLElement>(`button[data-job-id="${jobId}"]`) ?? filterRef.current,
    [],
  )
  // The row as last listed; the clicked one once it has left the page.
  const drawerJob = selected && (data?.jobs.find((job) => job.id === selected.id) ?? selected)

  return (
    <div className="relative h-full overflow-hidden">
      <div className="h-full overflow-y-auto">
        <div className="max-w-6xl space-y-5 p-8">
          <div className="flex flex-wrap items-center justify-between gap-3">
            <h1 className="text-2xl font-bold text-white">Job Queue</h1>
            <div className="flex items-center gap-3">
              <label className="flex items-center gap-2 text-sm text-[var(--c-text-secondary)]">
                Status
                <select
                  ref={filterRef}
                  value={filter}
                  onChange={(event) => {
                    if (!isFilter(event.target.value)) return
                    setFilter(event.target.value)
                    setOffset(0)
                  }}
                  className="h-8 rounded-md border border-[var(--c-border)] bg-[var(--c-bg-elevated)] px-2 text-sm text-[var(--c-text-primary)]"
                >
                  {FILTERS.map((value) => (
                    <option key={value} value={value}>
                      {value}
                    </option>
                  ))}
                </select>
              </label>
              <RefreshButton onClick={() => void refresh()} loading={refreshing} />
            </div>
          </div>

          {error ? (
            <div
              role="alert"
              className="flex flex-wrap items-center justify-between gap-3 rounded-[10px] border border-[var(--c-error)] px-4 py-3 text-sm"
            >
              <p className="break-words text-[var(--c-error)]">
                {apiErrorMessage(error)}
                {data ? ' The list below may be out of date.' : ''}
              </p>
              <button type="button" className={PAGE_BUTTON} onClick={() => void refresh()}>
                Retry
              </button>
            </div>
          ) : null}

          {/* A failed first load has nothing to show but the error above. */}
          {data || !error ? (
            <div className={isPlaceholderData ? 'opacity-50' : undefined} aria-busy={!data || isPlaceholderData}>
              <JobTable jobs={data?.jobs} selectedId={selected?.id ?? null} onSelect={openDrawer} />
            </div>
          ) : null}

          {data && data.total > 0 ? (
            <nav
              aria-label="Pages"
              className="flex items-center justify-between gap-3 text-sm text-[var(--c-text-secondary)]"
            >
              <p className="tabular-nums">
                {data.jobs.length > 0
                  ? `${data.offset + 1}–${data.offset + data.jobs.length} of ${data.total}`
                  : `0 of ${data.total}`}
              </p>
              <div className="flex gap-2">
                <button
                  type="button"
                  className={PAGE_BUTTON}
                  disabled={isPlaceholderData || offset === 0}
                  onClick={() => setOffset(Math.max(0, offset - PAGE_SIZE))}
                >
                  Previous
                </button>
                <button
                  type="button"
                  className={PAGE_BUTTON}
                  disabled={isPlaceholderData || offset + PAGE_SIZE >= data.total}
                  onClick={() => setOffset(offset + PAGE_SIZE)}
                >
                  Next
                </button>
              </div>
            </nav>
          ) : null}
        </div>
      </div>

      <JobDetailDrawer
        job={drawerJob}
        focusRequest={openRequest}
        onClose={closeDrawer}
        returnFocus={returnFocus}
      />
    </div>
  )
}
