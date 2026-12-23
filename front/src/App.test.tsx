import { screen, within } from '@testing-library/react'
import { http, HttpResponse } from 'msw'
import { describe, expect, it } from 'vitest'
import { App } from './App'
import { products } from './test/fixtures'
import { renderWithClient } from './test/render'
import { server } from './test/server'

describe('<App />', () => {
  it('shows the three views at once, without tabs', async () => {
    renderWithClient(<App />)

    expect(screen.getByRole('region', { name: 'Add product' })).toBeInTheDocument()
    expect(await screen.findByRole('row', { name: 'Product 1' })).toBeInTheDocument()
    expect(await screen.findByRole('row', { name: 'Document 1' })).toBeInTheDocument()
    expect(screen.queryByRole('tab')).not.toBeInTheDocument()
  })

  it('shows the 7 pipeline stages', () => {
    renderWithClient(<App />)
    const stages = screen.getByRole('list', { name: 'CDC pipeline' }).querySelectorAll('li')
    expect([...stages].map(li => li.textContent)).toEqual([
      '1front', '2api', '3postgres', '4debezium', '5kafka', '6sink', '7elasticsearch',
    ])
  })

  it('after an insert, the Postgres table reloads by itself', async () => {
    const created = { ...products[0], id: 3, name: 'Webcam' }
    let rows = products
    server.use(
      http.get('*/api/products', () => HttpResponse.json(rows)),
      http.post('*/api/products', () => {
        rows = [...products, created]
        return HttpResponse.json(created, { status: 201 })
      }),
    )
    const { user } = renderWithClient(<App />)
    await screen.findByRole('row', { name: 'Product 2' })

    const form = screen.getByRole('form', { name: 'Add product' })
    await user.type(within(form).getByLabelText('Name'), 'Webcam')
    await user.type(within(form).getByLabelText('Price'), '10')
    await user.click(within(form).getByRole('button', { name: 'Save' }))

    expect(await screen.findByRole('row', { name: 'Product 3' })).toBeInTheDocument()
  })
})
