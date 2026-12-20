import { useState, type ReactNode } from 'react'
import { Link } from 'react-router-dom'
import { useMutation, useQueryClient } from '@tanstack/react-query'
import { api, curl, GroupStatus, paths } from '../lib/api'
import { useApp } from '../lib/app'
import { ago } from '../lib/format'
import { ConfirmDelete, CurlPreview, ErrorNotice, LagBadge, Modal, Segmented, StateBadge } from './ui'
import { Select } from './Select'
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
        <td className="group-chevron"><IconChevron open={open} /></td>
        <td><b>{group.name}</b></td>
        {showTopic && <td><Link to={`/topics/${group.topic}?tab=consumers`} onClick={(e) => e.stopPropagation()}>{group.topic}</Link></td>}
        <td><StateBadge state={group.state} /></td>
        <td className="num">{group.members}</td>
        <td className="num">{group.partitions.length}</td>
        <td><LagBadge lag={group.totalLag} /></td>
        <td onClick={(e) => e.stopPropagation()}>
          <div className="row" style={{ justifyContent: 'flex-end', flexWrap: 'nowrap' }}>
            <Link className="btn sm" to={`/live?topic=${group.topic}&group=${group.name}`}><IconLive size={14} /> Consume</Link>
            <button className="btn sm" onClick={() => setResetting(true)} title="Reset offsets"><IconRewind size={14} /> Reset</button>
            <button className="btn sm danger icon" onClick={() => setDeleting(true)} aria-label="Delete group"><IconTrash size={14} /></button>
          </div>
        </td>
      </tr>
      {open && (
        <tr className="group-detail">
          <td colSpan={showTopic ? 8 : 7}>
            <GroupDetail group={group} instances={instances} />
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

/** Expanded view of one group: summary tiles over a table of its partitions. */
function GroupDetail({ group, instances }: { group: GroupStatus; instances: (string | null)[] }) {
  const committed = group.partitions.reduce((a, p) => a + p.committedOffset, 0)
  const behind = group.partitions.filter((p) => p.lag > 0)
  const latestBeat = group.partitions
    .filter((p) => p.live && p.lastHeartbeat)
    .sort((a, b) => new Date(b.lastHeartbeat!).getTime() - new Date(a.lastHeartbeat!).getTime())[0]
  const n = group.partitions.length

  return (
    <div className="group-detail-body">
      <div className="mini-tiles">
        <MiniTile label="Live members" value={instances.length} note={instances.length ? instances.join(', ') : 'Nobody is consuming'} />
        <MiniTile label="Committed" value={committed.toLocaleString()} note={`across ${n} partition${n === 1 ? '' : 's'}`} />
        <MiniTile
          label="Lag"
          value={group.totalLag.toLocaleString()}
          tone={group.totalLag ? (group.totalLag > 1000 ? 'critical' : 'warning') : undefined}
          note={!behind.length ? 'All partitions caught up'
            : behind.length === 1 ? `Partition ${behind[0].partition} behind`
            : `${behind.length} partitions behind`}
        />
        <MiniTile label="Last heartbeat" value={latestBeat ? ago(latestBeat.lastHeartbeat) : '–'} note={latestBeat ? `from ${latestBeat.instanceId}` : 'No live sessions'} />
      </div>
      <table className="group-table sub">
        <thead>
          <tr>
            <th className="num">Partition</th><th>Owner</th><th>Heartbeat</th>
            <th className="num">Committed</th><th className="num">Latest</th><th className="num">Lag</th>
          </tr>
        </thead>
        <tbody>
          {group.partitions.map((p) => (
            <tr key={p.partition}>
              <td className="num">{p.partition}</td>
              <td>{p.live ? <span className="mono">{p.instanceId}</span> : <span className="faint">unassigned</span>}</td>
              <td className="muted">{p.live ? ago(p.lastHeartbeat) : '–'}</td>
              <td className="num">{p.committedOffset.toLocaleString()}</td>
              <td className="num">{p.latestOffset?.toLocaleString() ?? '–'}</td>
              <td className={`num ${p.lag ? (p.lag > 1000 ? 'lag-critical' : 'lag-warning') : 'faint'}`}>{p.lag.toLocaleString()}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  )
}

function MiniTile({ label, value, note, tone }: { label: string; value: ReactNode; note: string; tone?: 'warning' | 'critical' }) {
  return (
    <div className="mini-tile">
      <span className="mini-tile-label">{label}</span>
      <span className={`mini-tile-value${tone ? ` lag-${tone}` : ''}`}>{value}</span>
      <span className="mini-tile-note" title={note}>{note}</span>
    </div>
  )
}

export function GroupTable({ groups, showTopic }: { groups: GroupStatus[]; showTopic?: boolean }) {
  return (
    <div className="table-wrap">
      <table className="group-table">
        <thead>
          <tr>
            <th className="group-chevron" />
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
        <div className="field">
          <span id="reset-partition">Partition</span>
          <Select labelledBy="reset-partition" value={String(partition)} onChange={(v) => setPartition(v)}
            options={[
              { value: 'all', label: 'All partitions', meta: `${group.partitions.length} partitions · ${group.totalLag ? `${group.totalLag.toLocaleString()} behind` : 'caught up'}` },
              ...group.partitions.map((p) => ({
                value: String(p.partition),
                label: `Partition ${p.partition}`,
                meta: `Committed ${p.committedOffset.toLocaleString()} · ${p.lag ? `${p.lag.toLocaleString()} behind` : 'caught up'}`,
              })),
            ]} />
        </div>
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
