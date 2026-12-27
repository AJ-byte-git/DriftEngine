// How the Job Queue writes ids and times. The API's timestamps are ISO-8601 UTC.

export function shortId(id: string): string {
  return id.length > 8 ? `${id.slice(0, 8)}…` : id
}

/** Seconds from `start` to `end`, or — while either is missing. */
export function duration(start: string | null, end: string | null): string {
  if (start === null || end === null) return '—'
  return `${Math.max(0, (Date.parse(end) - Date.parse(start)) / 1000).toFixed(1)} s`
}

export function timeAgo(iso: string, now: number): string {
  const seconds = Math.floor((now - Date.parse(iso)) / 1000)
  if (seconds < 5) return 'just now' // also a server clock slightly ahead
  if (seconds < 60) return `${seconds}s ago`
  if (seconds < 3600) return `${Math.floor(seconds / 60)}m ago`
  if (seconds < 86_400) return `${Math.floor(seconds / 3600)}h ago`
  return `${Math.floor(seconds / 86_400)}d ago`
}

export function localTime(iso: string | null): string {
  return iso === null ? '—' : new Date(iso).toLocaleString()
}
