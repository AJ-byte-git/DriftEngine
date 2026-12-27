import { Component, Suspense } from 'react'
import type { JSX, ReactNode } from 'react'

interface LoadErrorState {
  failed: boolean
}

/** A lazy page whose chunk cannot be fetched would otherwise blank the whole app. */
class LoadErrorBoundary extends Component<{ children: ReactNode }, LoadErrorState> {
  state: LoadErrorState = { failed: false }

  static getDerivedStateFromError(): LoadErrorState {
    return { failed: true }
  }

  render(): ReactNode {
    if (!this.state.failed) return this.props.children
    return (
      <div role="alert" className="space-y-3 p-8">
        <p className="text-[var(--c-text-primary)]">This page could not be shown.</p>
        <button
          type="button"
          // React.lazy remembers a failed import, so only a reload can fetch it again.
          onClick={() => window.location.reload()}
          className="rounded-md border border-[var(--c-border)] bg-[var(--c-bg-elevated)] px-3 py-1.5 text-sm text-[var(--c-text-primary)]"
        >
          Reload
        </button>
      </div>
    )
  }
}

/** Loading and failure states for a lazy-loaded page. */
export default function PageBoundary({ children }: { children: ReactNode }): JSX.Element {
  return (
    <LoadErrorBoundary>
      <Suspense
        fallback={
          <p role="status" className="p-8 text-sm text-[var(--c-text-secondary)]">
            Loading…
          </p>
        }
      >
        {children}
      </Suspense>
    </LoadErrorBoundary>
  )
}
