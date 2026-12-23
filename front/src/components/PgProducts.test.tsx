import { screen, waitFor, within } from '@testing-library/react'
import { http, HttpResponse } from 'msw'
import { describe, expect, it } from 'vitest'
import type { Product } from '../api/types'
import { products } from '../test/fixtures'
import { renderWithClient } from '../test/render'
import { server } from '../test/server'
import { PgProducts } from './PgProducts'

/** A mini in-memory "database" so GET reflects PUT / DELETE. */
function useInMemoryDb() {
  let rows: Product[] = structuredClone(products)
  const calls: string[] = []
  server.use(
    http.get('*/api/products', () => HttpResponse.json(rows)),
    http.put('*/api/products/:id', async ({ params, request }) => {
      const input = (await request.json()) as Partial<Product>
      calls.push(`PUT ${params.id} ${JSON.stringify(input)}`)
      rows = rows.map(r => (r.id === Number(params.id)
        ? { ...r, ...input, updated_at: '2026-12-09T11:00:00Z' } : r))
      return HttpResponse.json(rows.find(r => r.id === Number(params.id)))
    }),
    http.delete('*/api/products/:id', ({ params }) => {
      calls.push(`DELETE ${params.id}`)
      rows = rows.filter(r => r.id !== Number(params.id))
      return new HttpResponse(null, { status: 204 })
    }),
  )
  return calls
}

const row = (id: number) => screen.getByRole('row', { name: `Product ${id}` })

describe('<PgProducts />', () => {
  it('shows "Loading…" and then the Postgres rows', async () => {
    renderWithClient(<PgProducts />)
    expect(screen.getByText('Loading…')).toBeInTheDocument()

    expect(await screen.findByRole('row', { name: 'Product 1' })).toBeInTheDocument()
    expect(within(row(1)).getByLabelText('Name')).toHaveValue('Mechanical keyboard')
    expect(within(row(2)).getByLabelText('Price')).toHaveValue(329)
    expect(screen.queryByText('Loading…')).not.toBeInTheDocument()
  })

  it('shows "No data" when the table is empty', async () => {
    server.use(http.get('*/api/products', () => HttpResponse.json([])))
    renderWithClient(<PgProducts />)
    expect(await screen.findByText('No data')).toBeInTheDocument()
  })

  it('shows the error when the API fails', async () => {
    server.use(http.get('*/api/products', () =>
      HttpResponse.json({ detail: 'Postgres down' }, { status: 500 })))
    renderWithClient(<PgProducts />)
    expect(await screen.findByRole('alert')).toHaveTextContent('Postgres down')
  })

  it('edits a row: PUTs and reloads the list', async () => {
    const calls = useInMemoryDb()
    const { user } = renderWithClient(<PgProducts />)
    const name = within(await screen.findByRole('row', { name: 'Product 1' })).getByLabelText('Name')

    await user.clear(name)
    await user.type(name, 'Keyboard PRO')
    await user.click(within(row(1)).getByRole('button', { name: 'Save' }))

    await waitFor(() => expect(calls).toEqual([
      'PUT 1 {"name":"Keyboard PRO","description":"Brown switches, US layout","price":89.9}',
    ]))
    // The row is remounted with the Postgres version (new updated_at)
    await waitFor(() =>
      expect(within(row(1)).getByLabelText('Name')).toHaveValue('Keyboard PRO'))
  })

  it('deletes a row: DELETEs it and it disappears from the list', async () => {
    const calls = useInMemoryDb()
    const { user } = renderWithClient(<PgProducts />)
    await screen.findByRole('row', { name: 'Product 2' })

    await user.click(within(row(2)).getByRole('button', { name: 'Delete' }))

    await waitFor(() =>
      expect(screen.queryByRole('row', { name: 'Product 2' })).not.toBeInTheDocument())
    expect(calls).toEqual(['DELETE 2'])
    expect(row(1)).toBeInTheDocument()
  })

  it('shows the row error when the PUT fails', async () => {
    server.use(http.put('*/api/products/:id', () =>
      HttpResponse.json({ detail: 'Product not found' }, { status: 404 })))
    const { user } = renderWithClient(<PgProducts />)
    await screen.findByRole('row', { name: 'Product 1' })

    await user.click(within(row(1)).getByRole('button', { name: 'Save' }))

    expect(await screen.findByRole('alert')).toHaveTextContent('Product not found')
  })
})
