import type { Product, ProductInput, SearchHit } from './types'

/** HTTP error from the API, with the message already extracted from the FastAPI-style body. */
export class ApiError extends Error {
  constructor(
    public readonly status: number,
    message: string,
  ) {
    super(message)
    this.name = 'ApiError'
  }
}

/** The API returns {"detail": "text"} or {"detail": [{"msg": ...}, ...]} (422 errors), as FastAPI does. */
function messageFromBody(body: unknown, status: number): string {
  const detail = (body as { detail?: unknown } | null)?.detail
  if (typeof detail === 'string') return detail
  if (Array.isArray(detail)) {
    return detail.map((d: { loc?: unknown[]; msg?: string }) => {
      const field = d.loc?.at(-1)
      return field ? `${String(field)}: ${d.msg}` : String(d.msg)
    }).join('; ')
  }
  return `HTTP error ${status}`
}

async function request<T>(path: string, init: RequestInit = {}): Promise<T> {
  const res = await fetch(`/api${path}`, {
    ...init,
    headers: { 'Content-Type': 'application/json', ...init.headers },
  })
  if (!res.ok) {
    const body = await res.json().catch(() => null)
    throw new ApiError(res.status, messageFromBody(body, res.status))
  }
  return (res.status === 204 ? undefined : await res.json()) as T
}

export const api = {
  listProducts: () => request<Product[]>('/products'),

  createProduct: (input: ProductInput) =>
    request<Product>('/products', { method: 'POST', body: JSON.stringify(input) }),

  updateProduct: (id: number, input: ProductInput) =>
    request<Product>(`/products/${id}`, { method: 'PUT', body: JSON.stringify(input) }),

  deleteProduct: (id: number) => request<void>(`/products/${id}`, { method: 'DELETE' }),

  search: (q: string, signal?: AbortSignal) =>
    request<SearchHit[]>(`/search?q=${encodeURIComponent(q)}`, { signal }),
}
