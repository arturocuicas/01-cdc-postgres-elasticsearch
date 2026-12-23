import { screen, waitFor, within } from '@testing-library/react'
import { http, HttpResponse } from 'msw'
import { describe, expect, it } from 'vitest'
import { hits } from '../test/fixtures'
import { renderWithClient } from '../test/render'
import { server } from '../test/server'
import { EsProducts } from './EsProducts'

describe('<EsProducts />', () => {
  it('shows the documents with the CDC op, the Kafka offset and the lag', async () => {
    renderWithClient(<EsProducts />)
    const doc = await screen.findByRole('row', { name: 'Document 1' })

    expect(within(doc).getByText('Mechanical keyboard')).toBeInTheDocument()
    expect(within(doc).getByText('update')).toBeInTheDocument()
    expect(within(doc).getByText('7')).toBeInTheDocument()
    expect(within(doc).getByText('42 ms')).toBeInTheDocument()
    expect(within(screen.getByRole('row', { name: 'Document 2' })).getByText('snapshot')).toBeInTheDocument()
  })

  it('debounces: a single request with the final text', async () => {
    const queries: string[] = []
    server.use(http.get('*/api/search', ({ request }) => {
      const q = new URL(request.url).searchParams.get('q') ?? ''
      queries.push(q)
      return HttpResponse.json(q ? hits.slice(1) : hits)
    }))
    const { user } = renderWithClient(<EsProducts />)
    await screen.findByRole('row', { name: 'Document 1' })

    await user.type(screen.getByLabelText('Search'), 'monitr')

    await waitFor(() =>
      expect(screen.queryByRole('row', { name: 'Document 1' })).not.toBeInTheDocument())
    expect(queries).toEqual(['', 'monitr'])
    expect(screen.getByRole('row', { name: 'Document 2' })).toBeInTheDocument()
  })

  it('shows a notice when the index is empty', async () => {
    server.use(http.get('*/api/search', () => HttpResponse.json([])))
    renderWithClient(<EsProducts />)
    expect(await screen.findByText(/No results/)).toBeInTheDocument()
  })

  it('shows the error when Elasticsearch is unavailable', async () => {
    server.use(http.get('*/api/search', () =>
      HttpResponse.json({ detail: 'Elasticsearch unavailable' }, { status: 503 })))
    renderWithClient(<EsProducts />)
    expect(await screen.findByRole('alert')).toHaveTextContent('Elasticsearch unavailable')
  })
})
