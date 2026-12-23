import { useState } from 'react'
import type { CdcMeta } from '../api/types'
import { useDebouncedValue } from '../hooks/useDebouncedValue'
import { SEARCH_REFRESH_MS, useSearch } from '../hooks/useSearch'
import { cdcLag } from '../format'
import { Panel } from './Panel'
import { StatusMessage } from './StatusMessage'

/** A document indexed less than this long ago is highlighted: it just arrived through CDC. */
const FRESH_MS = 4000

function lagClass(cdc?: CdcMeta) {
  // For the snapshot the "lag" only measures how long the pipeline took to start: not an alarm
  if (!cdc?.source_ts_ms || cdc.op === 'snapshot') return 'muted'
  const ms = cdc.indexed_at_ms - cdc.source_ts_ms
  return ms < 1000 ? 'lag-ok' : ms < 5000 ? 'lag-warn' : 'lag-bad'
}

export function EsProducts() {
  const [q, setQ] = useState('')
  const debouncedQ = useDebouncedValue(q, 300)
  const { data, isPending, error, dataUpdatedAt } = useSearch(debouncedQ)
  // dataUpdatedAt changes on every poll, so this value is recomputed every SEARCH_REFRESH_MS
  const now = dataUpdatedAt || Date.now()

  return (
    <Panel
      kind="es" title="Elasticsearch · CDC replica" path="GET /products/_search"
      meta={
        <>
          {data && <span className="count">{data.length} docs</span>}
          <span className={`live ${error ? 'down' : ''}`} title={`Refreshes every ${SEARCH_REFRESH_MS / 1000} s`}>
            {error ? 'offline' : `live · ${SEARCH_REFRESH_MS / 1000}s`}
          </span>
        </>
      }
    >
      <div className="search">
        <span className="prompt" aria-hidden="true">?q=</span>
        <input
          type="search" aria-label="Search" value={q} onChange={e => setQ(e.target.value)}
          placeholder="full text, typo tolerant…"
        />
      </div>
      <p className="hint muted">
        <b>lag</b> = time the sink indexed it − commit time in Postgres
      </p>
      <StatusMessage error={error} />
      <div className="table-wrap">
        <table>
          <thead>
            <tr>
              <th>ID</th><th>Name</th><th>Description</th><th className="num">Price</th>
              <th>Op</th><th className="num">Offset</th><th className="num">Lag</th>
            </tr>
          </thead>
          <tbody>
            {isPending && <tr><td colSpan={7} className="muted">Loading…</td></tr>}
            {data?.length === 0 && (
              <tr><td colSpan={7} className="muted">No results (has the pipeline started?)</td></tr>
            )}
            {data?.map(p => {
              const fresh = p._cdc && now - p._cdc.indexed_at_ms < FRESH_MS
              return (
                <tr key={p.id} aria-label={`Document ${p.id}`} className={fresh ? 'fresh' : undefined}>
                  <td className="id">{p.id}</td>
                  <td>{p.name}</td>
                  <td className="desc" title={p.description}>{p.description}</td>
                  <td className="num">{p.price}</td>
                  <td>{p._cdc && <span className={`op op-${p._cdc.op}`}>{p._cdc.op}</span>}</td>
                  <td className="num">{p._cdc?.kafka_offset ?? ''}</td>
                  <td className={`num ${lagClass(p._cdc)}`}>{cdcLag(p._cdc)}</td>
                </tr>
              )
            })}
          </tbody>
        </table>
      </div>
    </Panel>
  )
}
