const STAGES = [
  { n: 1, name: 'front', kind: 'app' },
  { n: 2, name: 'api', kind: 'app' },
  { n: 3, name: 'postgres', kind: 'pg' },
  { n: 4, name: 'debezium', kind: 'cdc' },
  { n: 5, name: 'kafka', kind: 'cdc' },
  { n: 6, name: 'sink', kind: 'cdc' },
  { n: 7, name: 'elasticsearch', kind: 'es' },
] as const

/** Strip with the CDC pipeline stages, numbered as in the diagram. */
export function Pipeline() {
  return (
    <ol className="pipeline" aria-label="CDC pipeline">
      {STAGES.map(s => (
        <li key={s.n} className={`stage stage-${s.kind}`}>
          <span className="stage-n">{s.n}</span>
          {s.name}
        </li>
      ))}
    </ol>
  )
}
