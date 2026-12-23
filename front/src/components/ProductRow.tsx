import { useState } from 'react'
import type { Product } from '../api/types'
import { useDeleteProduct, useUpdateProduct } from '../hooks/useProducts'
import { formatDate, formatTime } from '../format'
import { StatusMessage } from './StatusMessage'

/**
 * Editable row. Keeps a local draft; the parent sets key = id + updated_at, so when
 * Postgres returns a new version the row resets itself.
 */
export function ProductRow({ product }: { product: Product }) {
  const [draft, setDraft] = useState({
    name: product.name,
    description: product.description,
    price: String(product.price),
  })
  const update = useUpdateProduct()
  const remove = useDeleteProduct()
  const busy = update.isPending || remove.isPending
  const error = update.error ?? remove.error

  const set = (field: keyof typeof draft) => (e: React.ChangeEvent<HTMLInputElement>) =>
    setDraft(d => ({ ...d, [field]: e.target.value }))

  return (
    <>
      <tr aria-label={`Product ${product.id}`}>
        <td className="id">{product.id}</td>
        <td><input aria-label="Name" className="name" value={draft.name} onChange={set('name')} /></td>
        <td><input aria-label="Description" className="desc-input" value={draft.description} onChange={set('description')} /></td>
        <td>
          <input aria-label="Price" type="number" step="0.01" min="0" className="price"
            value={draft.price} onChange={set('price')} />
        </td>
        <td className="muted nowrap" title={formatDate(product.updated_at)}>{formatTime(product.updated_at)}</td>
        <td>
          <div className="row-tools">
          <button
            className="small" disabled={busy}
            onClick={() => update.mutate({
              id: product.id,
              input: { name: draft.name.trim(), description: draft.description.trim(), price: Number(draft.price) },
            })}
          >
            Save
          </button>
          <button className="small danger" disabled={busy} onClick={() => remove.mutate(product.id)}>
            Delete
          </button>
          </div>
        </td>
      </tr>
      {error && (
        <tr>
          <td colSpan={6}><StatusMessage error={error} /></td>
        </tr>
      )}
    </>
  )
}

