interface Props {
  error?: unknown
  success?: React.ReactNode
}

/** Accessible error / success message (role=alert / role=status) for tests and screen readers. */
export function StatusMessage({ error, success }: Props) {
  if (error) {
    const msg = error instanceof Error ? error.message : String(error)
    return <div role="alert" className="msg error">❌ {msg}</div>
  }
  if (success) return <div role="status" className="msg ok">✅ {success}</div>
  return null
}
