import { renderHook, waitFor } from '@testing-library/react'
import { http, HttpResponse } from 'msw'
import { describe, expect, it } from 'vitest'
import { hits } from '../test/fixtures'
import { wrapper } from '../test/render'
import { server } from '../test/server'
import { useSearch } from './useSearch'

describe('useSearch', () => {
  it('queries Elasticsearch again periodically (polling)', async () => {
    let calls = 0
    server.use(http.get('*/api/search', () => {
      calls++
      return HttpResponse.json(calls === 1 ? [] : hits)
    }))
    const { result } = renderHook(() => useSearch('', 20), { wrapper: wrapper() })

    // The 1st response is empty; only a later poll brings the documents that "arrived" through CDC
    await waitFor(() => expect(result.current.data).toHaveLength(2))
    expect(calls).toBeGreaterThanOrEqual(2)
  })

  it('does not poll when refetchInterval is false', async () => {
    let calls = 0
    server.use(http.get('*/api/search', () => {
      calls++
      return HttpResponse.json(hits)
    }))
    const { result } = renderHook(() => useSearch('', false), { wrapper: wrapper() })
    await waitFor(() => expect(result.current.isSuccess).toBe(true))
    await new Promise(r => setTimeout(r, 60))
    expect(calls).toBe(1)
  })
})
