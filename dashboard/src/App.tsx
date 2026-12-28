import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { lazy } from 'react'
import type { JSX } from 'react'
import { BrowserRouter, Link, Route, Routes, useLocation } from 'react-router-dom'
import { Toaster } from 'react-hot-toast'
import PageBoundary from './components/PageBoundary'
import Sidebar from './components/Sidebar'
import Overview from './pages/Overview'

// Only the landing page is in the first chunk; the rest load when first visited.
const Analysis = lazy(() => import('./pages/Analysis'))
const ExplorerHistory = lazy(() => import('./pages/ExplorerHistory'))
const JobQueue = lazy(() => import('./pages/JobQueue'))
const PayloadTester = lazy(() => import('./pages/PayloadTester'))
const Pipeline = lazy(() => import('./pages/Pipeline'))
const ReviewQueue = lazy(() => import('./pages/ReviewQueue'))

const queryClient = new QueryClient({
  defaultOptions: {
    queries: {
      // No background refetching — all data is on-demand per spec
      refetchOnWindowFocus: false,
      retry: 1,
    },
  },
})

function NotFound(): JSX.Element {
  const { pathname } = useLocation()
  return (
    <div className="space-y-3 p-8">
      <h1 className="text-2xl font-bold text-white">Page not found</h1>
      <p className="break-all text-sm text-[var(--c-text-secondary)]">
        There is no page at {pathname}.
      </p>
      <Link to="/" className="text-sm text-[var(--c-text-primary)] underline">
        Go to the overview
      </Link>
    </div>
  )
}

function Pages(): JSX.Element {
  const { pathname } = useLocation()
  return (
    // Keyed, so a page that failed to load does not stay failed on the next one.
    <PageBoundary key={pathname}>
      <Routes>
        <Route path="/" element={<Overview />} />
        <Route path="/explorer" element={<ExplorerHistory />} />
        <Route path="/tester" element={<PayloadTester />} />
        <Route path="/analysis" element={<Analysis />} />
        <Route path="/review" element={<ReviewQueue />} />
        <Route path="/pipeline" element={<Pipeline />} />
        <Route path="/jobs" element={<JobQueue />} />
        <Route path="*" element={<NotFound />} />
      </Routes>
    </PageBoundary>
  )
}

export default function App() {
  return (
    <QueryClientProvider client={queryClient}>
      <BrowserRouter>
        <div className="flex h-screen overflow-hidden bg-gray-950">
          <Sidebar />
          <main className="flex-1 overflow-y-auto">
            <Pages />
          </main>
        </div>
        <Toaster
          position="bottom-right"
          toastOptions={{
            duration: 4000,
            style: {
              background: 'var(--c-bg-surface)',
              color: '#f3f4f6',
              border: '1px solid var(--c-border)',
              fontSize: '13px',
              borderRadius: '10px',
            },
            success: {
              iconTheme: { primary: '#4ade80', secondary: 'var(--c-bg-surface)' },
            },
            error: {
              iconTheme: { primary: '#f87171', secondary: 'var(--c-bg-surface)' },
              duration: 6000,
            },
          }}
        />
      </BrowserRouter>
    </QueryClientProvider>
  )
}
