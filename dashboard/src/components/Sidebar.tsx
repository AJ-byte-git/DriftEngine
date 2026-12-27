import {
  ActivitySquare,
  ClipboardList,
  Database,
  FlaskConical,
  LayoutDashboard,
  List,
  Sparkles,
  Workflow,
} from 'lucide-react'
import type { LucideIcon } from 'lucide-react'
import { NavLink } from 'react-router-dom'
import { useQuery } from '@tanstack/react-query'
import { api, reviewApi } from '../api/client'

interface NavItem {
  to: string
  label: string
  Icon: LucideIcon
  badgeKey?: string  // identifies which item gets a dynamic badge
}

const NAV_ITEMS: NavItem[] = [
  { to: '/',         label: 'Overview',           Icon: LayoutDashboard },
  { to: '/pipeline', label: 'Pipeline',           Icon: Workflow },
  { to: '/explorer', label: 'Explorer & History', Icon: Database },
  { to: '/tester',   label: 'Payload Tester',     Icon: FlaskConical },
  { to: '/analysis', label: 'Analysis',           Icon: Sparkles },
  { to: '/review',   label: 'Review Queue',       Icon: ClipboardList, badgeKey: 'review' },
  { to: '/jobs',     label: 'Job Queue',          Icon: List,          badgeKey: 'jobs' },
]

export default function Sidebar() {
  const { data: health } = useQuery({
    queryKey: ['health'],
    queryFn: api.health,
    refetchInterval: 30_000,
    staleTime: 0,
  })

  // Poll review queue count for the sidebar badge
  const { data: reviewData } = useQuery({
    queryKey: ['review-pending'],
    queryFn: reviewApi.pending,
    refetchInterval: 60_000,
    staleTime: 30_000,
  })

  const reviewCount =
    (reviewData?.pending_migrations.length ?? 0) +
    (reviewData?.unresolved_dlq.length ?? 0)

  // RUNNING jobs: only `total` is wanted, so the page is one job long.
  const { data: running, isError: runningFailed } = useQuery({
    queryKey: ['jobs', 'running-count'],
    queryFn: ({ signal }) => api.listJobs('RUNNING', { limit: 1 }, signal),
    refetchInterval: 30_000,
    networkMode: 'always',
  })
  const runningCount = runningFailed ? 0 : (running?.total ?? 0) // no badge for a stale count

  const dbOk = health?.database === 'ok'
  const apiOk = health?.api === 'ok'
  const allOk = dbOk && apiOk

  return (
    <aside className="flex w-60 flex-shrink-0 flex-col bg-[var(--c-bg-surface)] border-r border-[var(--c-border)]">
      {/* Brand */}
      <div className="px-5 py-5 border-b border-gray-800">
        <div className="flex items-center gap-2">
          <ActivitySquare size={18} className="text-indigo-400" />
          <p className="text-sm font-bold text-white tracking-tight">DriftEngine</p>
        </div>
        <p className="mt-0.5 text-xs text-gray-400 pl-6">Autonomous ETL Engine</p>
      </div>

      {/* Navigation */}
      <nav aria-label="Main" className="flex-1 px-3 py-4 space-y-1">
        {NAV_ITEMS.map(({ to, label, Icon, badgeKey }) => {
          const badge =
            badgeKey === 'review' ? reviewCount
            : badgeKey === 'jobs' ? runningCount
            : 0

          return (
            <NavLink
              key={to}
              to={to}
              end={to === '/'}
              className={({ isActive }) =>
                [
                  'flex items-center gap-3 rounded-lg px-3 py-2.5 text-sm transition-colors',
                  isActive
                    ? 'bg-[var(--c-accent)] text-white font-medium shadow-sm'
                    : 'text-gray-400 hover:bg-[var(--c-bg-elevated)] hover:text-gray-100',
                ].join(' ')
              }
            >
              {({ isActive }) => (
                <>
                  <Icon size={16} className={isActive ? 'text-white' : 'text-gray-500'} />
                  <span className="flex-1">{label}</span>
                  {badge > 0 && (
                    <span className={[
                      'rounded-full px-1.5 py-0.5 text-xs font-bold tabular-nums',
                      isActive
                        ? 'bg-white/20 text-white'
                        : 'bg-amber-500/20 text-amber-400 border border-amber-700',
                    ].join(' ')}>
                      {badge}
                      <span className="sr-only">{badgeKey === 'jobs' ? ' running' : ' pending'}</span>
                    </span>
                  )}
                </>
              )}
            </NavLink>
          )
        })}
      </nav>

      {/* Footer — live health dot */}
      <div className="px-5 py-3 border-t border-gray-800">
        <div className="flex items-center gap-2">
          <span
            className={[
              'h-2 w-2 rounded-full flex-shrink-0',
              health === undefined
                ? 'bg-gray-600'
                : allOk
                  ? 'bg-[var(--c-success)] animate-pulse'
                  : 'bg-[var(--c-error)]',
            ].join(' ')}
          />
          <p className="text-xs text-gray-600">
            {health === undefined
              ? 'Checking…'
              : allOk
                ? 'All systems ok'
                : 'Service degraded'}
          </p>
        </div>
        <p className="mt-1 text-xs text-gray-500 pl-4">:8000</p>
      </div>
    </aside>
  )
}
