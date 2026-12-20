import { useState } from 'react'
import { useMutation, useQueryClient } from '@tanstack/react-query'
import { api, CreateTopicRequest, curl, paths } from '../lib/api'
import { useApp } from '../lib/app'
import { CurlPreview, ErrorNotice, Modal } from './ui'
import { Select } from './Select'

const NAME = /^[a-zA-Z0-9_]+$/

export default function CreateTopicModal({ onClose, onCreated }: { onClose: () => void; onCreated: (name: string) => void }) {
  const { user, toast } = useApp()
  const qc = useQueryClient()
  const [name, setName] = useState('')
  const [partitions, setPartitions] = useState(3)
  const [retention, setRetention] = useState(168)
  const [cleanup, setCleanup] = useState<'delete' | 'compact'>('delete')
  const [environment, setEnvironment] = useState<'dev' | 'staging' | 'prod'>('dev')
  const [description, setDescription] = useState('')
  const [ownerTeam, setOwnerTeam] = useState('')
  const [tags, setTags] = useState('')
  const [schema, setSchema] = useState('')
  const [createGroup, setCreateGroup] = useState('default')

  const nameError = name && !NAME.test(name) ? 'Use letters, numbers and underscores only (it becomes a table name).' : ''
  let schemaError = ''
  let schemaValue: unknown
  if (schema.trim()) {
    try { schemaValue = JSON.parse(schema) } catch { schemaError = 'Schema must be valid JSON' }
  }

  const body: CreateTopicRequest = {
    partitions, retentionHours: retention, cleanupPolicy: cleanup, type: 'classic', environment,
    ...(description && { description }),
    ...(ownerTeam && { ownerTeam }),
    ...(tags.trim() && { tags: tags.split(',').map((t) => t.trim()).filter(Boolean) }),
    ...(schemaValue !== undefined && { schemaType: 'json' as const, schemaDefinition: schemaValue }),
  }

  const create = useMutation({
    mutationFn: async () => {
      await api.createTopic(user, name, body)
      if (createGroup.trim()) await api.createGroup(user, name, createGroup.trim())
    },
    onSuccess: () => {
      toast('good', `Topic ${name} created`, createGroup.trim() ? `With consumer group "${createGroup.trim()}"` : undefined)
      qc.invalidateQueries({ queryKey: ['overview'] })
      onCreated(name)
    },
  })

  const valid = name && !nameError && !schemaError && partitions >= 1 && partitions <= 100 && retention >= 1 && retention <= 720

  return (
    <Modal
      title="Create topic"
      onClose={onClose}
      wide
      footer={
        <>
          <button className="btn" onClick={onClose}>Cancel</button>
          <button className="btn primary" disabled={!valid || create.isPending} onClick={() => create.mutate()}>
            {create.isPending ? 'Creating…' : 'Create topic'}
          </button>
        </>
      }
    >
      <ErrorNotice error={create.error} />
      <label className="field">
        <span>Name</span>
        <input autoFocus placeholder="orders" value={name} onChange={(e) => setName(e.target.value)} />
        {nameError ? <span className="err">{nameError}</span> : <span className="hint">Letters, numbers and underscores.</span>}
      </label>

      <div className="form-grid">
        <label className="field">
          <span>Partitions</span>
          <input type="number" min={1} max={100} value={partitions} onChange={(e) => setPartitions(Number(e.target.value))} />
          <span className="hint">1–100. Fixed after creation: keys are hashed across this many partitions.</span>
        </label>
        <label className="field">
          <span>Retention (hours)</span>
          <input type="number" min={1} max={720} value={retention} onChange={(e) => setRetention(Number(e.target.value))} />
          <span className="hint">Up to 720 hours (30 days).</span>
        </label>
        <div className="field">
          <span id="ct-cleanup">Cleanup policy</span>
          <Select labelledBy="ct-cleanup" value={cleanup} onChange={setCleanup}
            options={[
              { value: 'delete', label: 'delete', meta: 'Drop data when the topic is deleted' },
              { value: 'compact', label: 'compact', meta: 'Keep data, archive the topic' },
            ]} />
        </div>
        <div className="field">
          <span id="ct-type">Type</span>
          <Select labelledBy="ct-type" value="classic" disabled onChange={() => {}}
            options={[{ value: 'classic', label: 'classic' }]} />
          <span className="hint">Priority topics are not available yet.</span>
        </div>
        <div className="field">
          <span id="ct-env">Environment</span>
          <Select labelledBy="ct-env" value={environment} onChange={setEnvironment}
            options={[
              { value: 'dev', label: 'dev', meta: 'Development' },
              { value: 'staging', label: 'staging', meta: 'Pre-production testing' },
              { value: 'prod', label: 'prod', meta: 'Production' },
            ]} />
        </div>
        <label className="field">
          <span>Create consumer group</span>
          <input placeholder="Leave empty to skip" value={createGroup} onChange={(e) => setCreateGroup(e.target.value)} />
        </label>
      </div>

      <details>
        <summary>Description, owner, tags and schema</summary>
        <div className="stack" style={{ marginTop: 12, gap: 14 }}>
          <label className="field"><span>Description</span><input value={description} onChange={(e) => setDescription(e.target.value)} /></label>
          <div className="form-grid">
            <label className="field"><span>Owner team</span><input value={ownerTeam} onChange={(e) => setOwnerTeam(e.target.value)} /></label>
            <label className="field"><span>Tags</span><input placeholder="billing, demo" value={tags} onChange={(e) => setTags(e.target.value)} /></label>
          </div>
          <label className="field">
            <span>JSON schema (stored with the topic, not enforced)</span>
            <textarea rows={5} value={schema} onChange={(e) => setSchema(e.target.value)} placeholder='{"type": "object"}' />
            {schemaError && <span className="err">{schemaError}</span>}
          </label>
        </div>
      </details>

      <CurlPreview command={curl('POST', `${paths.t(user, name || '<topic>')}`, body)} />
    </Modal>
  )
}
