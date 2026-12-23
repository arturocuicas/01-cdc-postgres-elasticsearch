import { http, HttpResponse } from 'msw'
import { describe, expect, it } from 'vitest'
import { server } from '../test/server'
import { api, ApiError } from './client'

describe('api client', () => {
  it('encodes the search text in the query string', async () => {
    let url = ''
    server.use(http.get('*/api/search', ({ request }) => {
      url = request.url
      return HttpResponse.json([])
    }))
    await api.search('monitor 27" & café')
    expect(new URL(url).searchParams.get('q')).toBe('monitor 27" & café')
  })

  it('returns undefined on a 204', async () => {
    server.use(http.delete('*/api/products/:id', () => new HttpResponse(null, { status: 204 })))
    await expect(api.deleteProduct(1)).resolves.toBeUndefined()
  })

  it('turns a FastAPI-style text detail into an ApiError', async () => {
    server.use(http.put('*/api/products/:id', () =>
      HttpResponse.json({ detail: 'Product not found' }, { status: 404 })))
    const err = await api.updateProduct(99, { name: 'x', description: '', price: 1 }).catch(e => e)
    expect(err).toBeInstanceOf(ApiError)
    expect(err).toMatchObject({ status: 404, message: 'Product not found' })
  })

  it('flattens FastAPI-style 422 validation errors', async () => {
    server.use(http.post('*/api/products', () => HttpResponse.json({
      detail: [
        { loc: ['body', 'name'], msg: 'String should have at least 1 character' },
        { loc: ['body', 'price'], msg: 'Input should be greater than or equal to 0' },
      ],
    }, { status: 422 })))
    await expect(api.createProduct({ name: '', description: '', price: -1 })).rejects.toThrow(
      'name: String should have at least 1 character; price: Input should be greater than or equal to 0',
    )
  })

  it('uses a generic message when the body is not JSON', async () => {
    server.use(http.get('*/api/products', () => new HttpResponse('Bad Gateway', { status: 502 })))
    await expect(api.listProducts()).rejects.toThrow('HTTP error 502')
  })
})
