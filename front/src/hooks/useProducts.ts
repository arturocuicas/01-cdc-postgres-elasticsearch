import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { api } from '../api/client'
import type { ProductInput } from '../api/types'

export const productKeys = {
  all: ['products'] as const,
}

/** Product list from Postgres. */
export function useProducts() {
  return useQuery({ queryKey: productKeys.all, queryFn: api.listProducts })
}

/**
 * Mutations only write to Postgres. Afterwards they invalidate the Postgres list; the
 * Elasticsearch one is NOT touched: it updates by itself when the CDC event arrives.
 */
export function useCreateProduct() {
  const qc = useQueryClient()
  return useMutation({
    mutationFn: (input: ProductInput) => api.createProduct(input),
    onSuccess: () => qc.invalidateQueries({ queryKey: productKeys.all }),
  })
}

export function useUpdateProduct() {
  const qc = useQueryClient()
  return useMutation({
    mutationFn: ({ id, input }: { id: number; input: ProductInput }) => api.updateProduct(id, input),
    onSuccess: () => qc.invalidateQueries({ queryKey: productKeys.all }),
  })
}

export function useDeleteProduct() {
  const qc = useQueryClient()
  return useMutation({
    mutationFn: (id: number) => api.deleteProduct(id),
    onSuccess: () => qc.invalidateQueries({ queryKey: productKeys.all }),
  })
}
