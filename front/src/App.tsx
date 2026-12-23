import { AddProduct } from './components/AddProduct'
import { EsProducts } from './components/EsProducts'
import { PgProducts } from './components/PgProducts'
import { Pipeline } from './components/Pipeline'

export function App() {
  return (
    <div className="app">
      <header className="app-header">
        <div>
          <h1>
            <span className="prompt">$</span> sd01<span className="muted">/</span>cdc
            <span className="cursor" aria-hidden="true" />
          </h1>
          <p className="muted">
            You write to Postgres → Debezium reads the WAL → Kafka → the sink indexes into Elasticsearch.
            Compare both tables.
          </p>
        </div>
        <Pipeline />
      </header>

      <main className="layout">
        <AddProduct />
        <div className="compare">
          <PgProducts />
          <EsProducts />
        </div>
      </main>
    </div>
  )
}
