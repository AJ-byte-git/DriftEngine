import { useQuery, useQueryClient } from '@tanstack/react-query'
import { BookOpen, ChevronDown, ChevronUp, Send, Upload, Workflow } from 'lucide-react'
import toast from 'react-hot-toast'
import { useRef, useState } from 'react'
import { useNavigate } from 'react-router-dom'
import { api, apiErrorMessage } from '../api/client'
import DiffView from '../components/DiffView'
import ExecutionTrace from '../components/ExecutionTrace'
import type { IngestResponse } from '../types'

type InputMethod = 'file' | 'manual'

interface ParsedPayload {
  table: string
  payload: Record<string, unknown>
}

// ── Example payload library ───────────────────────────────────────────────────

interface Example {
  label: string
  description: string
  category: string
  body: ParsedPayload
}

const EXAMPLES: Example[] = [
  {
    label: 'New tenant (clean insert)',
    description: 'All known columns present — no drift expected, direct INSERT.',
    category: 'No Drift',
    body: {
      table: 'tenants',
      payload: {
        company_name: 'Acme Corp',
        domain: 'acmecorp.example',
        billing_email: 'billing@acmecorp.example',
        plan_tier: 'growth',
        account_status: 'active',
        created_at: '2026-09-23T10:00:00Z',
        updated_at: '2026-09-23T10:00:00Z',
      },
    },
  },
  {
    label: 'New scalar column',
    description: 'Introduces "referral_source" — triggers NEW_SCALAR drift, rule-based ADD COLUMN TEXT.',
    category: 'Scalar Drift',
    body: {
      table: 'tenants',
      payload: {
        company_name: 'Driftco',
        domain: 'driftco.example',
        billing_email: 'hello@driftco.example',
        plan_tier: 'starter',
        account_status: 'active',
        created_at: '2026-09-23T11:00:00Z',
        updated_at: '2026-09-23T11:00:00Z',
        referral_source: 'product-hunt',
      },
    },
  },
  {
    label: 'Layer 1 override — timestamps',
    description: 'New "trial_ends_at" and "activated_at" columns match *_at pattern → TIMESTAMPTZ override.',
    category: 'Scalar Drift',
    body: {
      table: 'tenants',
      payload: {
        company_name: 'Timely Inc',
        domain: 'timely.example',
        billing_email: 'ops@timely.example',
        plan_tier: 'enterprise',
        account_status: 'active',
        created_at: '2026-09-23T09:00:00Z',
        updated_at: '2026-09-23T09:00:00Z',
        trial_ends_at: '2026-10-23T00:00:00Z',
        activated_at: '2026-09-23T09:05:00Z',
      },
    },
  },
  {
    label: 'Layer 1 override — monetary + ID',
    description: '"mrr_amount" → NUMERIC(18,4), "reseller_id" → BIGINT via Layer 1 naming rules.',
    category: 'Scalar Drift',
    body: {
      table: 'tenants',
      payload: {
        company_name: 'Revenueify',
        domain: 'revenueify.example',
        billing_email: 'finance@revenueify.example',
        plan_tier: 'enterprise',
        account_status: 'active',
        created_at: '2026-09-23T08:00:00Z',
        updated_at: '2026-09-23T08:00:00Z',
        mrr_amount: 4999.99,
        reseller_id: 88,
      },
    },
  },
  {
    label: 'Nested object — JSONB path',
    description: '"address" is a nested object → NEW_NESTED drift → SemanticAgent → LLM → ADD COLUMN JSONB.',
    category: 'Nested Drift',
    body: {
      table: 'tenants',
      payload: {
        company_name: 'Nestify',
        domain: 'nestify-dev.example',
        billing_email: 'admin@nestify-dev.example',
        plan_tier: 'growth',
        account_status: 'active',
        created_at: '2026-09-23T07:00:00Z',
        updated_at: '2026-09-23T07:00:00Z',
        address: {
          street: '123 Main St',
          city: 'San Francisco',
          country: 'US',
          zip: '94105',
        },
      },
    },
  },
  {
    label: 'Nested array — event series',
    description: '"audit_log" is an array → NEW_NESTED, Layer 1 matches *_log → JSONB override.',
    category: 'Nested Drift',
    body: {
      table: 'tenants',
      payload: {
        company_name: 'Auditron',
        domain: 'auditron.example',
        billing_email: 'security@auditron.example',
        plan_tier: 'enterprise',
        account_status: 'active',
        created_at: '2026-09-23T06:00:00Z',
        updated_at: '2026-09-23T06:00:00Z',
        audit_log: [
          { event: 'login', ts: '2026-09-23T06:01:00Z', user: 'admin' },
          { event: 'plan_change', ts: '2026-09-23T06:02:00Z', user: 'admin' },
        ],
      },
    },
  },
  {
    label: 'New user (clean insert)',
    description: 'Insert into users table — no drift if table and columns already exist.',
    category: 'No Drift',
    body: {
      table: 'users',
      payload: {
        tenant_id: 1,
        email: 'newuser@example.com',
        full_name: 'Alex Rivera',
        role: 'member',
        created_at: '2026-09-23T10:30:00Z',
      },
    },
  },
  {
    label: 'User with new scalar fields',
    description: 'Adds "last_login_ip" (TEXT) and "login_count" (BIGINT via *_count rule).',
    category: 'Scalar Drift',
    body: {
      table: 'users',
      payload: {
        tenant_id: 2,
        email: 'drifted@example.com',
        full_name: 'Jordan Lee',
        role: 'admin',
        created_at: '2026-09-23T10:00:00Z',
        last_login_ip: '192.168.1.42',
        login_count: 14,
      },
    },
  },
]

const CATEGORIES = Array.from(new Set(EXAMPLES.map((e) => e.category)))

// ── Helpers ───────────────────────────────────────────────────────────────────

function tryParse(text: string): { ok: true; data: ParsedPayload } | { ok: false; error: string } {
  let parsed: unknown
  try {
    parsed = JSON.parse(text)
  } catch {
    return { ok: false, error: 'Invalid JSON — check syntax.' }
  }
  if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) {
    return { ok: false, error: 'JSON must be an object.' }
  }
  const obj = parsed as Record<string, unknown>
  if (typeof obj['table'] !== 'string' || !obj['table']) {
    return { ok: false, error: 'Missing required string field "table".' }
  }
  if (
    typeof obj['payload'] !== 'object' ||
    obj['payload'] === null ||
    Array.isArray(obj['payload'])
  ) {
    return { ok: false, error: 'Missing required object field "payload".' }
  }
  return {
    ok: true,
    data: {
      table: obj['table'] as string,
      payload: obj['payload'] as Record<string, unknown>,
    },
  }
}

const CATEGORY_COLOURS: Record<string, string> = {
  'No Drift':     'bg-gray-800 text-gray-400 border-gray-700',
  'Scalar Drift': 'bg-blue-900/40 text-blue-400 border-blue-800',
  'Nested Drift': 'bg-purple-900/40 text-purple-400 border-purple-800',
}

// ── Component ─────────────────────────────────────────────────────────────────

export default function PayloadTester() {
  const queryClient = useQueryClient()
  const navigate = useNavigate()
  const fileInputRef = useRef<HTMLInputElement>(null)

  const [method, setMethod] = useState<InputMethod>('manual')
  const [rawText, setRawText] = useState('')
  const [parseError, setParseError] = useState<string | null>(null)
  const [parsed, setParsed] = useState<ParsedPayload | null>(null)
  const [dragging, setDragging] = useState(false)

  const [sending, setSending] = useState(false)
  const [enqueueing, setEnqueueing] = useState(false)
  const [result, setResult] = useState<IngestResponse | null>(null)
  const [sendError, setSendError] = useState<string | null>(null)
  const [sentAt, setSentAt] = useState<string | null>(null)
  const [rawCollapsed, setRawCollapsed] = useState(true)

  // Example library state
  const [examplesOpen, setExamplesOpen] = useState(false)
  const [activeCategory, setActiveCategory] = useState(CATEGORIES[0])

  const { data: historyData } = useQuery({
    queryKey: ['history', 'etl_db', result?.table],
    queryFn: () => api.history('etl_db', result!.table),
    enabled: !!result?.table && result.terminal_status === 'SUCCESS',
    staleTime: 0,
  })

  function processText(text: string) {
    const res = tryParse(text)
    if (res.ok) {
      setParsed(res.data)
      setParseError(null)
    } else {
      setParsed(null)
      setParseError(res.error)
    }
  }

  function loadExample(example: Example) {
    const text = JSON.stringify({ table: example.body.table, payload: example.body.payload }, null, 2)
    setRawText(text)
    setParsed(example.body)
    setParseError(null)
    setMethod('manual')
    setExamplesOpen(false)
  }

  function handleTextChange(e: React.ChangeEvent<HTMLTextAreaElement>) {
    setRawText(e.target.value)
    processText(e.target.value)
  }

  function handleFile(file: File) {
    if (!file.name.endsWith('.json')) {
      setParseError('Only .json files are accepted.')
      return
    }
    const reader = new FileReader()
    reader.onload = (e) => {
      const text = e.target?.result as string
      setRawText(text)
      processText(text)
    }
    reader.readAsText(file)
  }

  function handleFileInput(e: React.ChangeEvent<HTMLInputElement>) {
    const file = e.target.files?.[0]
    if (file) handleFile(file)
  }

  function handleDrop(e: React.DragEvent<HTMLDivElement>) {
    e.preventDefault()
    setDragging(false)
    const file = e.dataTransfer.files[0]
    if (file) handleFile(file)
  }

  async function handleSend() {
    if (!parsed) return
    setSending(true)
    setSendError(null)
    setResult(null)
    const ts = new Date().toISOString()
    setSentAt(ts)
    try {
      const res = await api.ingest(rawText)
      setResult(res)
      await queryClient.invalidateQueries({ queryKey: ['history', 'etl_db', parsed.table] })
      if (res.terminal_status === 'SUCCESS') {
        toast.success(`Ingested into "${res.table}" successfully`)
      } else if (res.terminal_status === 'DLQ') {
        toast.error(`Payload sent to DLQ — ${res.terminal_reason ?? 'check result panel'}`)
      } else if (res.terminal_status === 'PENDING_REVIEW') {
        toast('Schema change requires review', {
          icon: '⚠️',
          style: { background: '#451a03', border: '1px solid #92400e', color: '#fde68a' },
        })
      }
    } catch (err: unknown) {
      setSendError(apiErrorMessage(err))
      toast.error('Ingest request failed')
    } finally {
      setSending(false)
    }
  }

  /** Enqueues only; the Pipeline page follows the job from there. */
  async function handleSendAndTrack() {
    if (!parsed) return
    setEnqueueing(true)
    setSendError(null)
    setResult(null)
    try {
      const { job_id } = await api.enqueue(rawText)
      navigate(`/pipeline?job=${encodeURIComponent(job_id)}`)
    } catch (err: unknown) {
      setSendError(apiErrorMessage(err))
      toast.error('Ingest request failed')
    } finally {
      setEnqueueing(false)
    }
  }

  const statusColors: Record<string, string> = {
    SUCCESS:        'bg-green-900/50 border-green-700 text-green-300',
    DLQ:            'bg-red-900/50 border-red-700 text-red-300',
    PENDING_REVIEW: 'bg-amber-900/50 border-amber-700 text-amber-300',
  }

  const filteredExamples = EXAMPLES.filter((e) => e.category === activeCategory)

  return (
    <div className="flex h-full divide-x divide-gray-800">
      {/* ── Left panel — input ───────────────────────────────────────────── */}
      <div className="w-1/2 flex-shrink-0 px-8 py-6 space-y-5 overflow-y-auto">
        <h1 className="text-2xl font-bold text-white">Payload Tester</h1>

        {/* ── Example library ── */}
        <div className="rounded-[10px] border border-[var(--c-border)] overflow-hidden">
          <button
            onClick={() => setExamplesOpen((o) => !o)}
            aria-expanded={examplesOpen}
            className="w-full flex items-center justify-between px-4 py-3 bg-[var(--c-bg-surface)]
                       hover:bg-[var(--c-bg-elevated)] transition-colors text-sm font-medium text-gray-300"
          >
            <span className="flex items-center gap-2">
              <BookOpen size={14} className="text-indigo-400" />
              Example Payloads
              <span className="rounded-full bg-indigo-900/50 border border-indigo-800
                               px-1.5 py-0.5 text-xs text-indigo-400">
                {EXAMPLES.length}
              </span>
            </span>
            {examplesOpen
              ? <ChevronUp size={14} className="text-gray-500" />
              : <ChevronDown size={14} className="text-gray-500" />
            }
          </button>

          {examplesOpen && (
            <div className="bg-[color-mix(in_srgb,var(--c-bg-surface)_60%,transparent)] border-t border-[var(--c-border)]">
              {/* Category tabs */}
              <div className="flex gap-1 px-4 pt-3 pb-2">
                {CATEGORIES.map((cat) => (
                  <button
                    key={cat}
                    onClick={() => setActiveCategory(cat)}
                    aria-pressed={activeCategory === cat}
                    className={[
                      'rounded-md px-3 py-1 text-xs font-medium transition-colors',
                      activeCategory === cat
                        ? 'bg-[var(--c-accent)] text-white'
                        : 'text-gray-500 hover:text-gray-300 hover:bg-[var(--c-bg-elevated)]',
                    ].join(' ')}
                  >
                    {cat}
                  </button>
                ))}
              </div>

              {/* Example list */}
              <ul className="px-3 pb-3 space-y-1.5">
                {filteredExamples.map((ex) => (
                  <li key={ex.label}>
                    <button
                      onClick={() => loadExample(ex)}
                      className="w-full text-left rounded-lg px-3 py-2.5 hover:bg-[var(--c-bg-elevated)]
                                 transition-colors group"
                    >
                      <div className="flex items-center gap-2">
                        <span className="text-sm text-gray-200 group-hover:text-white font-medium">
                          {ex.label}
                        </span>
                        <span
                          className={`ml-auto rounded border px-1.5 py-0.5 text-xs flex-shrink-0
                                      ${CATEGORY_COLOURS[ex.category] ?? 'bg-gray-800 text-gray-400 border-gray-700'}`}
                        >
                          {ex.body.table}
                        </span>
                      </div>
                      <p className="mt-0.5 text-xs text-gray-500 group-hover:text-gray-400">
                        {ex.description}
                      </p>
                    </button>
                  </li>
                ))}
              </ul>
            </div>
          )}
        </div>

        {/* Method toggle */}
        <div className="flex rounded-lg bg-gray-800 p-1 gap-1 w-fit">
          {(['manual', 'file'] as InputMethod[]).map((m) => (
            <button
              key={m}
              aria-pressed={method === m}
              onClick={() => {
                setMethod(m)
                setRawText('')
                setParsed(null)
                setParseError(null)
              }}
              className={[
                'rounded-md px-4 py-1.5 text-sm font-medium transition-colors',
                method === m
                  ? 'bg-gray-700 text-white shadow'
                  : 'text-gray-400 hover:text-gray-200',
              ].join(' ')}
            >
              {m === 'manual' ? 'Manual Input' : 'File Upload'}
            </button>
          ))}
        </div>

        {/* File method */}
        {method === 'file' && (
          // The button is the keyboard way in; its click bubbles to the drop zone.
          <div
            onDragOver={(e) => { e.preventDefault(); setDragging(true) }}
            onDragLeave={() => setDragging(false)}
            onDrop={handleDrop}
            onClick={() => fileInputRef.current?.click()}
            className={[
              'cursor-pointer rounded-xl border-2 border-dashed px-6 py-12 text-center transition-colors',
              dragging
                ? 'border-indigo-500 bg-indigo-950/30'
                : 'border-gray-700 hover:border-gray-500 bg-[color-mix(in_srgb,var(--c-bg-surface)_40%,transparent)]',
            ].join(' ')}
          >
            <button type="button" className="mx-auto flex flex-col items-center gap-2 text-sm text-gray-400">
              <Upload size={24} className="text-gray-600" />
              {dragging ? 'Drop it!' : 'Drag & drop a .json file here, or click to browse'}
            </button>
            <input
              ref={fileInputRef}
              type="file"
              accept=".json"
              className="hidden"
              onChange={handleFileInput}
            />
          </div>
        )}

        {/* Manual method */}
        {method === 'manual' && (
          <textarea
            aria-label="JSON payload"
            value={rawText}
            onChange={handleTextChange}
            rows={12}
            spellCheck={false}
            placeholder={`{\n  "table": "your_table_name",\n  "payload": { ... }\n}`}
            className="w-full rounded-lg bg-[var(--c-bg-elevated)] border border-[var(--c-border)] px-4 py-3
                       font-mono text-sm text-gray-100 placeholder:text-[var(--c-text-secondary)]
                       focus:outline-none focus:ring-2 focus:ring-indigo-500 resize-none"
          />
        )}

        {/* JSON preview (file method) */}
        {method === 'file' && rawText && !parseError && (
          <pre className="rounded-lg bg-gray-950 border border-gray-800 px-4 py-3
                          text-xs font-mono text-gray-300 overflow-x-auto max-h-48 whitespace-pre-wrap">
            {rawText}
          </pre>
        )}

        {/* Validation error */}
        {parseError && (
          <p className="text-sm text-red-400 bg-red-950/30 border border-red-800 rounded-md px-3 py-2">
            {parseError}
          </p>
        )}

        {/* Valid badge */}
        {parsed && !parseError && (
          <p className="text-xs text-green-400">
            ✓ Valid — targeting table{' '}
            <span className="font-mono font-bold">{parsed.table}</span>
          </p>
        )}

        {/* Send buttons */}
        <div className="flex flex-wrap gap-3">
          <button
            onClick={() => void handleSend()}
            disabled={!parsed || sending || enqueueing}
            className="flex items-center gap-2 rounded-lg bg-[var(--c-accent)] px-5 py-2.5 text-sm
                       font-semibold text-white hover:bg-[var(--c-accent-hover)] transition-colors
                       disabled:opacity-40 disabled:cursor-not-allowed"
          >
            {sending
              ? <span className="h-4 w-4 rounded-full border-2 border-white/30 border-t-white animate-spin" />
              : <Send size={14} />
            }
            {sending ? 'Sending…' : 'Send to Ingest API'}
          </button>
          <button
            onClick={() => void handleSendAndTrack()}
            disabled={!parsed || sending || enqueueing}
            title="Enqueue the payload and follow the job on the Pipeline page"
            className="flex items-center gap-2 rounded-lg border border-[var(--c-border)] bg-[var(--c-bg-elevated)]
                       px-5 py-2.5 text-sm font-semibold text-[var(--c-text-primary)] transition-colors
                       enabled:hover:bg-[var(--c-bg-node-active)] disabled:opacity-40 disabled:cursor-not-allowed"
          >
            <Workflow size={14} />
            {enqueueing ? 'Enqueueing…' : 'Send & track'}
          </button>
        </div>
      </div>

      {/* ── Right panel — result ─────────────────────────────────────────── */}
      <div className="flex-1 px-8 py-6 overflow-y-auto space-y-6">
        <h2 className="text-lg font-semibold text-gray-300">Result</h2>

        {!result && !sendError && !sending && (
          <div className="flex flex-col items-center justify-center py-16 text-center space-y-3">
            <Send size={32} className="text-gray-700" />
            <p className="text-sm text-gray-600">
              Pick an example or write a payload, then hit Send.
            </p>
          </div>
        )}

        {sending && (
          <div className="flex items-center gap-3 text-sm text-gray-500">
            <span className="h-4 w-4 rounded-full border-2 border-gray-700 border-t-indigo-400 animate-spin" />
            Waiting for response… (LLM payloads can take up to 60s)
          </div>
        )}

        {sendError && (
          <div className="rounded-[10px] bg-red-950/30 border border-red-800 px-5 py-4">
            <p className="text-sm font-medium text-red-400 mb-1">Request Failed</p>
            <p className="text-xs text-red-300/70 font-mono">{sendError}</p>
          </div>
        )}

        {result && (
          <>
            {/* ── Status badge ── */}
            <div
              className={`inline-flex rounded-xl border px-4 py-2 text-lg font-bold ${
                statusColors[result.terminal_status ?? ''] ??
                'bg-gray-800 border-gray-700 text-gray-300'
              }`}
            >
              {result.terminal_status ?? 'UNKNOWN'}
            </div>

            {result.terminal_reason && (
              <p className="text-sm text-gray-400">{result.terminal_reason}</p>
            )}

            {/* ── DLQ block ── */}
            {result.terminal_status === 'DLQ' && (
              <div className="rounded-[10px] bg-red-950/20 border border-red-900 px-5 py-4 space-y-1">
                <p className="text-xs font-semibold uppercase tracking-widest text-red-500">
                  Dead-Letter Queue
                </p>
                <p className="text-sm text-red-300">{result.terminal_reason}</p>
                <p className="text-xs text-gray-500 mt-2">
                  Payload saved to dead-letter queue for manual review.
                </p>
              </div>
            )}

            {/* ── Execution Trace ── */}
            <div className="rounded-[10px] border border-[var(--c-border)] bg-[color-mix(in_srgb,var(--c-bg-surface)_40%,transparent)] px-5 py-5">
              <ExecutionTrace result={result} />
            </div>

            {/* ── Schema diff (SUCCESS only) ── */}
            {result.terminal_status === 'SUCCESS' && sentAt && (
              <div>
                <h3 className="mb-3 text-xs font-semibold uppercase tracking-widest text-gray-500">
                  Schema Changes Applied
                </h3>
                <DiffView entries={historyData?.history ?? []} sentAt={sentAt} />
              </div>
            )}

            {/* ── Raw response (collapsible) ── */}
            <div>
              <button
                onClick={() => setRawCollapsed((c) => !c)}
                aria-expanded={!rawCollapsed}
                className="flex items-center gap-1.5 text-xs text-gray-600 hover:text-gray-400 transition-colors"
              >
                {rawCollapsed
                  ? <><ChevronDown size={12} /> Show raw response</>
                  : <><ChevronUp size={12} /> Hide raw response</>
                }
              </button>
              {!rawCollapsed && (
                <pre className="mt-2 rounded-lg bg-gray-950 border border-gray-800 px-4 py-3
                                text-xs font-mono text-gray-400 overflow-x-auto whitespace-pre-wrap">
                  {JSON.stringify(result, null, 2)}
                </pre>
              )}
            </div>
          </>
        )}
      </div>
    </div>
  )
}
