import { useProducts } from '../hooks/useProducts'
import { Panel } from './Panel'
import { ProductRow } from './ProductRow'
import { StatusMessage } from './StatusMessage'

export function PgProducts() {
  const { data, isPending, error } = useProducts()

  return (
    <Panel
      kind="pg" title="Postgres · source of truth" path="postgres://catalog/public.products"
      meta={data && <span className="count">{data.length} rows</span>}
    >
      <StatusMessage error={error} />
      <div className="table-wrap">
        <table>
          <thead>
            <tr><th>ID</th><th>Name</th><th>Description</th><th className="num">Price</th><th>Updated</th><th></th></tr>
          </thead>
          <tbody>
            {isPending && <tr><td colSpan={6} className="muted">Loading…</td></tr>}
            {data?.length === 0 && <tr><td colSpan={6} className="muted">No data</td></tr>}
            {data?.map(p => <ProductRow key={`${p.id}-${p.updated_at}`} product={p} />)}
          </tbody>
        </table>
      </div>
    </Panel>
  )
}
