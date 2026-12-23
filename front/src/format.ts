import type { CdcMeta } from './api/types'

export const formatDate = (iso?: string | null) => (iso ? new Date(iso).toLocaleString() : '')

/** Time only (hh:mm:ss): in the table what matters is which row changed a moment ago. */
export const formatTime = (iso?: string | null) =>
  iso ? new Date(iso).toLocaleTimeString([], { hour12: false }) : ''

/** End-to-end delay: commit in Postgres -> document indexed by the sink. */
export function cdcLag(cdc?: CdcMeta): string {
  if (!cdc?.indexed_at_ms || !cdc.source_ts_ms) return ''
  return `${cdc.indexed_at_ms - cdc.source_ts_ms} ms`
}
