import { useState, type FormEvent } from 'react'
import { useCreateProduct } from '../hooks/useProducts'
import { Panel } from './Panel'
import { StatusMessage } from './StatusMessage'

const empty = { name: '', description: '', price: '' }

export function AddProduct() {
  const [form, setForm] = useState(empty)
  const create = useCreateProduct()

  const set = (field: keyof typeof empty) => (e: React.ChangeEvent<HTMLInputElement>) =>
    setForm(f => ({ ...f, [field]: e.target.value }))

  const onSubmit = (e: FormEvent) => {
    e.preventDefault()
    create.mutate(
      { name: form.name.trim(), description: form.description.trim(), price: Number(form.price) },
      { onSuccess: () => setForm(empty) },
    )
  }

  return (
    <Panel kind="pg" title="Add product" path="INSERT INTO products">
      <form className="grid" onSubmit={onSubmit} aria-label="Add product">
        <input aria-label="Name" placeholder="Name" required value={form.name} onChange={set('name')} />
        <input aria-label="Description" placeholder="Description" value={form.description} onChange={set('description')} />
        <input
          aria-label="Price" placeholder="Price" type="number" step="0.01" min="0" required
          value={form.price} onChange={set('price')}
        />
        <button className="primary" disabled={create.isPending}>
          {create.isPending ? 'Saving…' : 'Save'}
        </button>
      </form>
      <StatusMessage
        error={create.error}
        success={create.data && (
          <>Inserted into Postgres with id <b>{create.data.id}</b>. Watch it reach Elasticsearch ↓</>
        )}
      />
    </Panel>
  )
}
