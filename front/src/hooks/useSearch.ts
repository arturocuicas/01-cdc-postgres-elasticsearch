import { keepPreviousData, useQuery } from '@tanstack/react-query'
import { api } from '../api/client'

export const SEARCH_REFRESH_MS = 2000

/**
 * Elasticsearch search with periodic refresh, to watch the CDC changes arrive.
 * keepPreviousData keeps the table from "flickering" while typing in the search box.
 */
export function useSearch(q: string, refetchInterval: number | false = SEARCH_REFRESH_MS) {
  return useQuery({
    queryKey: ['search', q],
    queryFn: ({ signal }) => api.search(q, signal),
    refetchInterval,
    placeholderData: keepPreviousData,
  })
}
