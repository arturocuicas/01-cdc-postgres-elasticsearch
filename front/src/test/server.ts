import { http, HttpResponse } from 'msw'
import { setupServer } from 'msw/node'
import { hits, products } from './fixtures'

/** Default API responses. Each test can override them with server.use(...). */
export const handlers = [
  http.get('*/api/products', () => HttpResponse.json(products)),
  http.get('*/api/search', () => HttpResponse.json(hits)),
]

export const server = setupServer(...handlers)
