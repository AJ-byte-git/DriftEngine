import { RefreshCw } from 'lucide-react'

interface RefreshButtonProps {
  onClick: () => void
  loading?: boolean
}

export default function RefreshButton({ onClick, loading = false }: RefreshButtonProps) {
  return (
    <button
      onClick={onClick}
      disabled={loading}
      className="flex items-center gap-1.5 rounded-lg bg-gray-800 px-3 py-1.5 text-sm
                 text-gray-300 hover:bg-gray-700 hover:text-white transition-colors
                 disabled:opacity-50 disabled:cursor-not-allowed"
    >
      <RefreshCw size={13} className={loading ? 'animate-spin' : ''} />
      {loading ? 'Refreshing…' : 'Refresh'}
    </button>
  )
}
