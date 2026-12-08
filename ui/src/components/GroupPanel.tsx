import { useState } from 'react'
import { Link } from 'react-router-dom'
import { useMutation, useQueryClient } from '@tanstack/react-query'
import { api, curl, GroupStatus, paths } from '../lib/api'
import { useApp } from '../lib/app'
import { ago } from '../lib/format'
import { ColumnChart } from './charts'
import { ConfirmDelete, CurlPreview, ErrorNotice, LagBadge, Modal, Segmented, StateBadge } from './ui'
import { IconChevron, IconLive, IconRewind, IconTrash } from './icons'

/** One consumer group: summary row that expands into lag per partition and assignments. */
export function GroupRow({ group, showTopic, defaultOpen }: { group: GroupStatus; showTopic?: boolean; defaultOpen?: boolean }) {
  const [open, setOpen] = useState(!!defaultOpen)
  const [resetting, setResetting] = useState(false)
  const [deleting, setDeleting] = useState(false)
  const { user, toast } = useApp()
  const qc = useQueryClient()
  const del = useMutation({
    mutationFn: () => api.deleteGroup(user, group.topic, group.name),
    onSuccess: () => {
      toast('good', `Consumer group ${group.name} deleted`)
      setDeleting(false)
      qc.invalidateQueries()
    },
    onError: (e) => toast('critical', 'Could not delete group', (e as Error).message),
  })
  const instances = [...new Set(group.partitions.filter((p) => p.live).map((p) => p.instanceId))]

  return (
    <>
      <tr className="clickable" onClick={() => setOpen((o) => !o)}>
        <td style={{ width: 28 }}><IconChevron open={open} /></td>
        <td><b>{group.name}</b></td>
        {showTopic && <td><Link to={`/topics/${group.topic}?tab=consumers`} onClick={(e) => e.stopPropagation()}>{group.topic}</Link></td>}
        <td><StateBadge state={group.state} /></td>
        <td className="num">{group.members}</td>
        <td className="num">{group.partitions.length}</td>
        <td><LagBadge lag={group.totalLag} /></td>
        <td onClick={(e) => e.stopPropagation()}>
          <div className="row" style={{ justifyContent: 'flex-end' }}>
            <Link className="btn sm" to={`/live?topic=${group.topic}&group=${group.name}`}><IconLive size={14} /> Consume</Link>
            <button className="btn sm" onClick={() => setResetting(true)} title="Reset offsets"><IconRewind size={14} /> Reset</button>
            <button className="btn sm ghost danger icon" onClick={() => setDeleting(true)} aria-label="Delete group"><IconTrash size={14} /></button>
          </div>
        </td>
      </tr>
      {open && (
        <tr className="msg-detail">
          <td colSpan={showTopic ? 8 : 7} style={{ padding: 16 }}>
            <div className="grid-2">
              <div>
                <h3 style={{ marginBottom: 4 }}>Lag per partition</h3>
                <p className="small muted" style={{ margin: '0 0 8px' }}>Latest offset minus committed offset</p>
                <ColumnChart
                  height={170}
                  data={group.partitions.map((p) => ({ label: String(p.partition), value: p.lag }))}
                  tooltip={(d) => <><b>Partition {d.label}</b><div>{d.value.toLocaleString()} behind</div></>}
                />
              </div>
              <div>
                <h3 style={{ marginBottom: 8 }}>
                  {instances.length ? `${instances.length} live member${instances.length > 1 ? 's' : ''}` : 'No live members'}
                </h3>
                <div className="table-wrap card" style={{ boxShadow: 'none' }}>
                  <table>
                    <thead><tr><th className="num">Part.</th><th className="num">Committed</th><th className="num">Latest</th><th className="num">Lag</th><th>Owner</th><th>Heartbeat</th></tr></thead>
                    <tbody>
                      {group.partitions.map((p) => (
                        <tr key={p.partition}>
                          <td className="num">{p.partition}</td>
                          <td className="num">{p.committedOffset}</td>
                          <td className="num">{p.latestOffset ?? '–'}</td>
                          <td className="num">{p.lag}</td>
                          <td>{p.live ? <span className="mono">{p.instanceId}</span> : <span className="faint">unassigned</span>}</td>
                          <td className="muted">{p.live ? ago(p.lastHeartbeat) : '–'}</td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              </div>
            </div>
          </td>
        </tr>
      )}
      {resetting && <ResetOffsetsModal group={group} onClose={() => setResetting(false)} />}
      {deleting && (
        <ConfirmDelete name={group.name} what="consumer group" busy={del.isPending} onCancel={() => setDeleting(false)} onConfirm={() => del.mutate()}>
          <p style={{ margin: 0 }}>This removes the group and its committed offsets for topic <b>{group.topic}</b>. Messages are not affected.</p>
        </ConfirmDelete>
      )}
    </>
  )
}

export function GroupTable({ groups, showTopic }: { groups: GroupStatus[]; showTopic?: boolean }) {
  return (
    <div className="table-wrap">
      <table>
        <thead>
          <tr>
            <th />
            <th>Group</th>
            {showTopic && <th>Topic</th>}
            <th>State</th>
            <th className="num">Members</th>
            <th className="num">Partitions</th>
            <th>Lag</th>
            <th />
          </tr>
        </thead>
        <tbody>
          {groups.map((g) => <GroupRow key={`${g.topic}/${g.name}`} group={g} showTopic={showTopic} defaultOpen={groups.length === 1} />)}
        </tbody>
      </table>
    </div>
  )
}

function ResetOffsetsModal({ group, onClose }: { group: GroupStatus; onClose: () => void }) {
  const { user, toast } = useApp()
  const qc = useQueryClient()
  const [position, setPosition] = useState<'earliest' | 'latest' | 'offset'>('earliest')
  const [partition, setPartition] = useState<string>('all')
  const [offset, setOffset] = useState(0)
  const body = {
    ...(partition !== 'all' && { partition: Number(partition) }),
    position,
    ...(position === 'offset' && { offset }),
  }
  const reset = useMutation({
    mutationFn: () => api.resetOffsets(user, group.topic, group.name, body),
    onSuccess: () => {
      toast('good', `Offsets reset for ${group.name}`)
      qc.invalidateQueries()
      onClose()
    },
  })
  const live = group.members > 0

  return (
    <Modal
      title={`Reset offsets: ${group.name}`}
      onClose={onClose}
      footer={
        <>
          <button className="btn" onClick={onClose}>Cancel</button>
          <button className="btn primary" disabled={live || reset.isPending} onClick={() => reset.mutate()}>Reset offsets</button>
        </>
      }
    >
      {live && <div className="notice warning">This group has live members. Stop them first, or they will overwrite the new offsets on their next ack.</div>}
      <ErrorNotice error={reset.error} />
      <div className="field">
        <span>Move to</span>
        <Segmented
          value={position}
          onChange={setPosition}
          options={[
            { id: 'earliest', label: 'Earliest (replay all)' },
            { id: 'latest', label: 'Latest (skip backlog)' },
            { id: 'offset', label: 'Specific offset' },
          ]}
        />
      </div>
      <div className="form-grid">
        <label className="field">
          <span>Partition</span>
          <select value={partition} onChange={(e) => setPartition(e.target.value)}>
            <option value="all">All partitions</option>
            {group.partitions.map((p) => <option key={p.partition} value={p.partition}>Partition {p.partition}</option>)}
          </select>
        </label>
        {position === 'offset' && (
          <label className="field">
            <span>Committed offset</span>
            <input type="number" min={0} value={offset} onChange={(e) => setOffset(Number(e.target.value))} />
            <span className="hint">Consumers resume from the next message after this offset.</span>
          </label>
        )}
      </div>
      <CurlPreview command={curl('POST', `${paths.t(user, group.topic)}/consumer/${group.name}/offsets`, body)} />
    </Modal>
  )
}
