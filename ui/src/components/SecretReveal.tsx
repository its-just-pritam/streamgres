import { Code } from './ui'

/** A freshly generated client secret, with the one-time warning and a ready-to-run producer call. */
export default function SecretReveal({ tenantId, secret }: { tenantId: string; secret: string }) {
  return (
    <div className="stack" style={{ gap: 12 }}>
      <div className="notice warning">
        Copy this client secret now. It is stored only as a hash and cannot be shown again.
      </div>
      <Code>{secret}</Code>
      <p className="small muted" style={{ margin: 0 }}>
        Producers send it in the <code>X-Client-Secret</code> header:
      </p>
      <Code>{`curl -X POST 'http://localhost:8080/user/${tenantId}/ingest/<topic>' \\
  -H 'X-Client-Secret: ${secret}' \\
  -H 'Content-Type: application/json' \\
  -d '[{"messageKey": "order-42", "message": "{\\"status\\":\\"paid\\"}"}]'`}</Code>
    </div>
  )
}
