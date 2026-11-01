import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { BrowserRouter, Route, Routes } from 'react-router-dom'
import { Toaster } from 'react-hot-toast'
import Sidebar from './components/Sidebar'
import Analysis from './pages/Analysis'
import ExplorerHistory from './pages/ExplorerHistory'
import Overview from './pages/Overview'
import PayloadTester from './pages/PayloadTester'
import ReviewQueue from './pages/ReviewQueue'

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
            </Routes>
          </main>
        </div>
        <Toaster
          position="bottom-right"
          toastOptions={{
            duration: 4000,
            style: {
              background: '#1f2937',
              color: '#f3f4f6',
              border: '1px solid #374151',
              fontSize: '13px',
              borderRadius: '10px',
            },
            success: {
              iconTheme: { primary: '#4ade80', secondary: '#1f2937' },
            },
            error: {
              iconTheme: { primary: '#f87171', secondary: '#1f2937' },
              duration: 6000,
            },
          }}
        />
      </BrowserRouter>
    </QueryClientProvider>
  )
}
