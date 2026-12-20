import { useState } from 'react'
import { useMutation, useQueryClient } from '@tanstack/react-query'
import { api } from '../lib/api'
import { useApp } from '../lib/app'
import { dateTime } from '../lib/format'
import { Card, ErrorNotice, Modal } from '../components/ui'
import SecretReveal from '../components/SecretReveal'

/** The signed-in tenant: profile and the producer client secret. */
export default function AccountPage() {
  const { session, toast } = useApp()
  const queryClient = useQueryClient()
  const [confirming, setConfirming] = useState(false)
  const [secret, setSecret] = useState<string | null>(null)
  const rotate = useMutation({
    mutationFn: api.rotateClientSecret,
    onSuccess: (r) => {
      setSecret(r.clientSecret)
      setConfirming(false)
      queryClient.invalidateQueries({ queryKey: ['me'] })
      toast('good', 'New client secret generated', 'The previous secret no longer works.')
    },
  })
  if (session.status !== 'signed-in') return null
  const me = session.me

  return (
    <>
      <div className="page-head">
        <div>
          <h1>Account</h1>
          <p>Your tenant and the credentials producers use to send messages.</p>
        </div>
      </div>
      <div className="stack" style={{ gap: 16 }}>
        <Card title="Tenant">
          <dl className="kv">
            <dt>Tenant id</dt><dd><code>{me.tenantId}</code></dd>
            <dt>Created</dt><dd>{me.createdAt ? dateTime(me.createdAt) : '—'}</dd>
            <dt>Signed requests</dt><dd>{me.hasPublicKey ? 'Public key registered' : 'No public key registered'}</dd>
          </dl>
        </Card>
        <Card
          title="Client secret"
          subtitle="Producers authenticate ingestion with this secret. The console itself uses your sign-in session."
          actions={
            <button className="btn" onClick={() => (me.clientSecretCreatedAt ? setConfirming(true) : rotate.mutate())} disabled={rotate.isPending}>
              {me.clientSecretCreatedAt ? 'Regenerate secret' : 'Generate secret'}
            </button>
          }
        >
          {secret ? (
            <SecretReveal tenantId={me.tenantId} secret={secret} />
          ) : (
            <p className="small muted" style={{ margin: 0 }}>
              {me.clientSecretCreatedAt
                ? `Current secret generated ${dateTime(me.clientSecretCreatedAt)}. It is stored only as a hash and cannot be shown again.`
                : 'This tenant has no client secret yet, so producers cannot send messages to it.'}
            </p>
          )}
          <ErrorNotice error={rotate.error} />
        </Card>
      </div>

      {confirming && (
        <Modal
          title="Regenerate client secret"
          onClose={() => setConfirming(false)}
          footer={
            <>
              <button className="btn" onClick={() => setConfirming(false)}>Cancel</button>
              <button className="btn danger solid" disabled={rotate.isPending} onClick={() => rotate.mutate()}>
                {rotate.isPending ? 'Generating…' : 'Regenerate'}
              </button>
            </>
          }
        >
          <p style={{ margin: 0 }}>
            The current secret stops working immediately. Producers still using it get 401 until they are given the new one.
          </p>
        </Modal>
      )}
    </>
  )
}
