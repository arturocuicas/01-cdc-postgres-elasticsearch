import type { Product, SearchHit } from '../api/types'

export const products: Product[] = [
  { id: 1, name: 'Mechanical keyboard', description: 'Brown switches, US layout', price: 89.9,
    created_at: '2026-12-09T10:00:00Z', updated_at: '2026-12-09T10:00:00Z' },
  { id: 2, name: 'Monitor 27"', description: 'IPS 1440p 144Hz', price: 329,
    created_at: '2026-12-09T10:00:00Z', updated_at: '2026-12-09T10:00:00Z' },
]

export const hits: SearchHit[] = [
  { ...products[0], _score: 1,
    _cdc: { op: 'update', lsn: 26801624, source_ts_ms: 1_000, indexed_at_ms: 1_042, kafka_offset: 7 } },
  { ...products[1], _score: 1,
    _cdc: { op: 'snapshot', lsn: 26800000, source_ts_ms: 500, indexed_at_ms: 800, kafka_offset: 1 } },
]
