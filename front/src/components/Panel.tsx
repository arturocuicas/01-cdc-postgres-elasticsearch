import type { ReactNode } from 'react'

interface Props {
  /** Accent color: pg (Postgres), es (Elasticsearch). */
  kind: 'pg' | 'es'
  title: string
  /** Small text to the left of the title, styled as a "path" or command. */
  path: string
  /** Content on the right of the bar (counters, "live" status, etc.). */
  meta?: ReactNode
  children: ReactNode
  className?: string
}

/** Terminal-style window: a bar with traffic lights + path, and a body. */
export function Panel({ kind, title, path, meta, children, className }: Props) {
  return (
    <section className={`panel panel-${kind} ${className ?? ''}`} aria-label={title}>
      <header className="panel-bar">
        <span className="dots" aria-hidden="true"><i /><i /><i /></span>
        <span className="panel-path">{path}</span>
        <h2 className="panel-title">{title}</h2>
        {meta && <span className="panel-meta">{meta}</span>}
      </header>
      <div className="panel-body">{children}</div>
    </section>
  )
}
