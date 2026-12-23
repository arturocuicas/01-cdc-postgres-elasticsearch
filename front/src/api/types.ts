/** A row of the products table in Postgres (source of truth). */
export interface Product {
  id: number
  name: string
  description: string
  price: number
  created_at: string
  updated_at: string
}

/** Data sent when creating / editing. */
export interface ProductInput {
  name: string
  description: string
  price: number
}

/** CDC metadata the sink adds to each Elasticsearch document. */
export interface CdcMeta {
  op: 'snapshot' | 'insert' | 'update' | 'delete'
  lsn: number | null
  source_ts_ms: number | null
  indexed_at_ms: number
  kafka_offset: number
}

/** Document returned by /api/search (the Elasticsearch replica). */
export interface SearchHit extends Product {
  _score: number | null
  _cdc?: CdcMeta
}
