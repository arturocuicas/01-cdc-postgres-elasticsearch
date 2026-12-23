import { screen } from '@testing-library/react'
import { http, HttpResponse, delay } from 'msw'
import { describe, expect, it } from 'vitest'
import { products } from '../test/fixtures'
import { renderWithClient } from '../test/render'
import { server } from '../test/server'
import { AddProduct } from './AddProduct'

describe('<AddProduct />', () => {
  it('POSTs the form data, shows the id and clears the form', async () => {
    let body: unknown
    server.use(http.post('*/api/products', async ({ request }) => {
      body = await request.json()
      return HttpResponse.json({ ...products[0], id: 42 }, { status: 201 })
    }))
    const { user } = renderWithClient(<AddProduct />)

    await user.type(screen.getByLabelText('Name'), '  Webcam ')
    await user.type(screen.getByLabelText('Description'), '1080p')
    await user.type(screen.getByLabelText('Price'), '59.99')
    await user.click(screen.getByRole('button', { name: 'Save' }))

    expect(await screen.findByRole('status')).toHaveTextContent('Inserted into Postgres with id 42')
    expect(body).toEqual({ name: 'Webcam', description: '1080p', price: 59.99 })
    expect(screen.getByLabelText('Name')).toHaveValue('')
    expect(screen.getByLabelText('Price')).toHaveValue(null)
  })

  it('disables the button while the request is in flight', async () => {
    server.use(http.post('*/api/products', async () => {
      await delay(50)
      return HttpResponse.json(products[0], { status: 201 })
    }))
    const { user } = renderWithClient(<AddProduct />)

    await user.type(screen.getByLabelText('Name'), 'X')
    await user.type(screen.getByLabelText('Price'), '1')
    await user.click(screen.getByRole('button', { name: 'Save' }))

    expect(screen.getByRole('button', { name: 'Saving…' })).toBeDisabled()
    expect(await screen.findByRole('button', { name: 'Save' })).toBeEnabled()
  })

  it('shows the API error and keeps what was typed', async () => {
    server.use(http.post('*/api/products', () =>
      HttpResponse.json({ detail: [{ loc: ['body', 'price'], msg: 'too big' }] }, { status: 422 })))
    const { user } = renderWithClient(<AddProduct />)

    await user.type(screen.getByLabelText('Name'), 'Webcam')
    await user.type(screen.getByLabelText('Price'), '5')
    await user.click(screen.getByRole('button', { name: 'Save' }))

    expect(await screen.findByRole('alert')).toHaveTextContent('price: too big')
    expect(screen.getByLabelText('Name')).toHaveValue('Webcam')
  })
})
