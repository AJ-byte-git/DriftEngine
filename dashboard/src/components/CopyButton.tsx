import { Check, Copy } from 'lucide-react'
import toast from 'react-hot-toast'
import { useState } from 'react'

interface CopyButtonProps {
  text: string
  className?: string
}

export default function CopyButton({ text, className = '' }: CopyButtonProps) {
  const [copied, setCopied] = useState(false)

  async function handleCopy() {
    try {
      await navigator.clipboard.writeText(text)
      setCopied(true)
      toast.success('Copied to clipboard', { duration: 1500 })
      setTimeout(() => setCopied(false), 2000)
    } catch {
      toast.error('Clipboard unavailable')
    }
  }

  return (
    <button
      onClick={() => void handleCopy()}
      title={copied ? 'Copied!' : 'Copy to clipboard'}
      className={[
        'flex items-center gap-1 rounded px-1.5 py-1 text-xs transition-colors',
        copied
          ? 'text-green-400 bg-green-900/30'
          : 'text-gray-600 hover:text-gray-300 hover:bg-gray-700',
        className,
      ].join(' ')}
    >
      {copied ? <Check size={12} /> : <Copy size={12} />}
      {copied ? 'Copied' : 'Copy'}
    </button>
  )
}
