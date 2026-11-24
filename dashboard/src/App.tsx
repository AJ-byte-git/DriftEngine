import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { BrowserRouter, Route, Routes } from 'react-router-dom'
import { Toaster } from 'react-hot-toast'
import Sidebar from './components/Sidebar'
import Analysis from './pages/Analysis'
import ExplorerHistory from './pages/ExplorerHistory'
import Overview from './pages/Overview'
import PayloadTester from './pages/PayloadTester'
import ReviewQueue from './pages/ReviewQueue'

// Phase 1 stubs — replaced by the real pages in Phase 2 (Pipeline) and Phase 6 (Job Queue)
function PipelinePlaceholder(): JSX.Element {
  return (
    <div className="p-8">
      <h1 className="text-2xl font-bold text-white">Pipeline</h1>
      <p className="mt-2 text-sm text-gray-400">
        The live architecture canvas is coming soon.
      </p>
    </div>
  )
}

function JobQueuePlaceholder(): JSX.Element {
  return (
    <div className="p-8">
      <h1 className="text-2xl font-bold text-white">Job Queue</h1>
      <p className="mt-2 text-sm text-gray-400">
        The async job list is coming soon.
      </p>
    </div>
  )
}

const queryClient = new QueryClient({
  defaultOptions: {
    queries: {
      // No background refetching — all data is on-demand per spec
      refetchOnWindowFocus: false,
      retry: 1,
    },
  },
})

export default function App() {
  return (
    <QueryClientProvider client={queryClient}>
      <BrowserRouter>
        <div className="flex h-screen overflow-hidden bg-gray-950">
          <Sidebar />
          <main className="flex-1 overflow-y-auto">
            <Routes>
              <Route path="/" element={<Overview />} />
              <Route path="/explorer" element={<ExplorerHistory />} />
              <Route path="/tester" element={<PayloadTester />} />
              <Route path="/analysis" element={<Analysis />} />
              <Route path="/review" element={<ReviewQueue />} />
              <Route path="/pipeline" element={<PipelinePlaceholder />} />
              <Route path="/jobs" element={<JobQueuePlaceholder />} />
            </Routes>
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
