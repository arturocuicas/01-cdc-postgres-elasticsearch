import { describe, expect, it } from 'vitest'
import { cdcLag } from './format'

describe('cdcLag', () => {
  it('subtracts the Postgres commit time from the indexing time', () => {
    expect(cdcLag({ op: 'insert', lsn: 1, source_ts_ms: 1000, indexed_at_ms: 1250, kafka_offset: 0 })).toBe('250 ms')
  })

  it('returns empty when CDC metadata is missing', () => {
    expect(cdcLag(undefined)).toBe('')
    expect(cdcLag({ op: 'snapshot', lsn: null, source_ts_ms: null, indexed_at_ms: 1, kafka_offset: 0 })).toBe('')
  })
})
