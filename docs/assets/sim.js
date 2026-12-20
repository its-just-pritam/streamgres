/*
 * Step-through simulation of consumers talking to the broker (consuming.html#simulation).
 * Each scenario is a list of steps; the state shown for step n is rebuilt by replaying steps 0..n
 * from the scenario's starting state, so Back and jumping to any step are exact.
 */
(function () {
  var root = document.getElementById('sim')
  if (!root) return

  var TIMEOUT = 300
  var reduceMotion = window.matchMedia && matchMedia('(prefers-reduced-motion: reduce)').matches

  // ---------------------------------------------------------------- state helpers
  function fresh() {
    return {
      t: 0,
      latest: [4, 2, 3],            // newest offset in each partition of topic orders
      committed: [0, 0, 0],         // billing's committed offset per partition
      group: 'IDLE',
      sessions: [],                 // { id, p, owner, last }
      a: { on: true, assign: {}, batch: '–', conn: 'open', secret: 'current' },
      b: { on: false, assign: {}, batch: '–' },
      nextSession: 1
    }
  }
  function sess(s, id) { return s.sessions.filter(function (x) { return x.id === id })[0] }
  function beat(s, id) { var x = sess(s, id); if (x) x.last = s.t }
  function beatAll(s, owner) { s.sessions.forEach(function (x) { if (x.owner === owner) x.last = s.t }) }
  function newSession(s, p, owner) {
    var id = 's' + s.nextSession++
    s.sessions.push({ id: id, p: p, owner: owner, last: s.t })
    return id
  }
  function joinA(s) {
    s.sessions = []
    ;[0, 1, 2].forEach(function (p) { newSession(s, p, 'worker-a') })
    s.group = 'ACTIVE'
  }
  function assignFromBroker(s, who) {
    var map = {}
    s.sessions.filter(function (x) { return x.owner === who }).forEach(function (x) { map[x.p] = x.id })
    s[who === 'worker-a' ? 'a' : 'b'].assign = map
  }
  function joined() { var s = fresh(); joinA(s); assignFromBroker(s, 'worker-a'); return s }

  // ---------------------------------------------------------------- scenarios
  // step: from/to ('a' | 'broker' | 'b'), kind ('req' | 'res' | 'err' | 'self'), call, say, dt (seconds), apply(state)
  var SCENARIOS = [
    {
      id: 'happy', name: 'Join, read, ack', start: fresh,
      steps: [
        { from: 'a', to: 'broker', kind: 'req', call: 'join(orders, billing, worker-a)',
          say: 'worker-a asks to join group <b>billing</b>. It is the only instance, so the broker gives it all three partitions, one session each.',
          apply: joinA },
        { from: 'broker', to: 'a', kind: 'res', call: '3 assignments: p0→s1 · p1→s2 · p2→s3',
          say: 'The client keeps this partition → session map. Everything after this is per session.',
          apply: function (s) { assignFromBroker(s, 'worker-a') } },
        { from: 'a', to: 'broker', kind: 'req', call: 'listen(s1)', dt: 1,
          say: 'One heartbeat on <code>listen</code>. It refreshes s1\'s <code>lastUpdated</code>, then reads up to its batch size (10 by default, set on join) rows of p0 above the committed offset, 0.',
          apply: function (s) { beat(s, 's1') } },
        { from: 'broker', to: 'a', kind: 'res', call: '4 messages · offsets 1–4',
          apply: function (s) { s.a.batch = 'p0 · offsets 1–4' } },
        { from: 'a', to: 'a', kind: 'self', call: 'process offsets 1–4', dt: 2,
          say: 'The client does its work. Nothing is committed yet: if it crashed now, the messages would be delivered again.' },
        { from: 'a', to: 'broker', kind: 'req', call: 'ack(s1, p0, 4)',
          say: 'The ack commits offset 4 for p0 and also counts as a heartbeat.',
          apply: function (s) { s.committed[0] = 4; beat(s, 's1') } },
        { from: 'broker', to: 'a', kind: 'res', call: 'connected: true' },
        { from: 'a', to: 'broker', kind: 'req', call: 'listen(s1)', dt: 1, apply: function (s) { beat(s, 's1') } },
        { from: 'broker', to: 'a', kind: 'res', call: 'no messages',
          say: 'Nothing above offset 4 yet. New messages show up on a later heartbeat.',
          apply: function (s) { s.a.batch = 'p0 · none' } }
      ]
    },
    {
      id: 'redelivery', name: 'Redelivery', start: joined,
      steps: [
        { from: 'a', to: 'broker', kind: 'req', call: 'listen(s1)', dt: 1, apply: function (s) { beat(s, 's1') } },
        { from: 'broker', to: 'a', kind: 'res', call: '4 messages · offsets 1–4', apply: function (s) { s.a.batch = 'p0 · offsets 1–4' } },
        { from: 'a', to: 'a', kind: 'self', call: 'processes, but does not ack', dt: 2 },
        { from: 'a', to: 'broker', kind: 'req', call: 'listen(s1)', dt: 1, apply: function (s) { beat(s, 's1') } },
        { from: 'broker', to: 'a', kind: 'res', call: 'the same 4 messages · offsets 1–4',
          say: '<code>listen</code> is stateless: it always reads above the <em>committed</em> offset, which is still 0. Clients skip what they have already handled.',
          apply: function (s) { s.a.batch = 'p0 · offsets 1–4 (again)' } },
        { from: 'a', to: 'broker', kind: 'req', call: 'ack(s1, p0, 2)', apply: function (s) { s.committed[0] = 2; beat(s, 's1') } },
        { from: 'broker', to: 'a', kind: 'res', call: 'connected: true' },
        { from: 'a', to: 'broker', kind: 'req', call: 'listen(s1)', dt: 1, apply: function (s) { beat(s, 's1') } },
        { from: 'broker', to: 'a', kind: 'res', call: '2 messages · offsets 3–4',
          say: 'Only what is above the new committed offset, 2, comes back.',
          apply: function (s) { s.a.batch = 'p0 · offsets 3–4' } }
      ]
    },
    {
      id: 'rebalance', name: 'Rebalance', start: function () { var s = joined(); s.committed[0] = 4; return s },
      steps: [
        { from: 'b', to: 'broker', kind: 'req', call: 'join(orders, billing, worker-b)', dt: 5,
          say: 'worker-b joins. Partitions are dealt round-robin over [worker-a, worker-b]: p0 and p2 to worker-a, p1 to worker-b. worker-a\'s unexpired sessions are reused: s1 stays on p0, <b>s2 moves to p2</b>, and s3 is dropped.',
          apply: function (s) {
            s.b.on = true
            sess(s, 's1').last = s.t
            var s2 = sess(s, 's2'); s2.p = 2; s2.last = s.t
            s.sessions = s.sessions.filter(function (x) { return x.id !== 's3' })
            newSession(s, 1, 'worker-b')
          } },
        { from: 'broker', to: 'b', kind: 'res', call: '1 assignment: p1→s4', apply: function (s) { assignFromBroker(s, 'worker-b') } },
        { from: 'a', to: 'broker', kind: 'req', call: 'listen(s3)', dt: 1,
          say: 'worker-a does not know yet. Its map still says p2→s3.' },
        { from: 'broker', to: 'a', kind: 'err', call: 'NOT_FOUND: unknown or expired session',
          say: 's3 was dropped, so the <code>listen</code> stream ends with <code>NOT_FOUND</code>: the signal to refresh.',
          apply: function (s) { s.a.batch = 'stream ended' } },
        { from: 'a', to: 'broker', kind: 'req', call: 'refresh(worker-a)' },
        { from: 'broker', to: 'a', kind: 'res', call: '2 assignments: p0→s1 · p2→s2',
          say: 'worker-a keeps s1, and s2 now belongs to p2, not p1. That is why a client must map partition → session from the latest assignment only.',
          apply: function (s) { assignFromBroker(s, 'worker-a') } },
        { from: 'b', to: 'broker', kind: 'req', call: 'listen(s4)', dt: 1, apply: function (s) { beat(s, 's4') } },
        { from: 'broker', to: 'b', kind: 'res', call: '2 messages · offsets 1–2',
          say: 'worker-b starts p1 from billing\'s committed offset, wherever the previous owner left it.',
          apply: function (s) { s.b.batch = 'p1 · offsets 1–2' } }
      ]
    },
    {
      id: 'pulse', name: 'Slow batch + pulse', start: joined,
      steps: [
        { from: 'a', to: 'broker', kind: 'req', call: 'listen(s1)', dt: 1, apply: function (s) { beat(s, 's1') } },
        { from: 'broker', to: 'a', kind: 'res', call: '4 messages · offsets 1–4', apply: function (s) { s.a.batch = 'p0 · offsets 1–4' } },
        { from: 'a', to: 'a', kind: 'self', call: 'slow batch: 4 minutes', dt: 240,
          say: 'No call for 4 minutes. All three sessions have about a minute left of their 300 s timeout.' },
        { from: 'a', to: 'broker', kind: 'req', call: 'pulse(s1) · pulse(s2) · pulse(s3)',
          say: '<code>pulse</code> refreshes <code>lastUpdated</code> without fetching anything: the keep-alive for long processing. The client pulses every session it holds.',
          apply: function (s) { beatAll(s, 'worker-a') } },
        { from: 'broker', to: 'a', kind: 'res', call: 'connected: true' },
        { from: 'a', to: 'a', kind: 'self', call: 'still processing: 3 more minutes', dt: 180 },
        { from: 'a', to: 'broker', kind: 'req', call: 'ack(s1, p0, 4)', apply: function (s) { s.committed[0] = 4; beat(s, 's1') } },
        { from: 'broker', to: 'a', kind: 'res', call: 'connected: true',
          say: 'Committed. Without the pulses, the sessions would have expired after 5 minutes, the reaper would have reset the group, and this ack would have been refused.' }
      ]
    },
    {
      id: 'expiry', name: 'Session expires', start: joined,
      steps: [
        { from: 'a', to: 'broker', kind: 'req', call: 'listen(s1)', dt: 1, apply: function (s) { beat(s, 's1') } },
        { from: 'broker', to: 'a', kind: 'res', call: '4 messages · offsets 1–4', apply: function (s) { s.a.batch = 'p0 · offsets 1–4' } },
        { from: 'a', to: 'a', kind: 'self', call: 'slow batch: 6 minutes, no pulse', dt: 360,
          say: 'Every session of worker-a is now past its 300 s timeout.' },
        { from: 'broker', to: 'broker', kind: 'self', call: 'reaper: drop billing\'s sessions',
          say: 'The session reaper finds expired sessions and drops <em>every</em> session of the group, forcing a rebalance.',
          apply: function (s) { s.sessions = []; s.group = 'IDLE' } },
        { from: 'a', to: 'broker', kind: 'req', call: 'ack(s1, p0, 4)' },
        { from: 'broker', to: 'a', kind: 'res', call: 'connected: false',
          say: 'Nothing is committed, so offsets 1–4 will be delivered again.' },
        { from: 'a', to: 'broker', kind: 'req', call: 'refresh(worker-a)' },
        { from: 'broker', to: 'a', kind: 'res', call: 'no assignments',
          say: 'The group was reset, so there is nothing to refresh: join again.',
          apply: function (s) { s.a.assign = {} } },
        { from: 'a', to: 'broker', kind: 'req', call: 'join(orders, billing, worker-a)', dt: 1,
          apply: function (s) { [0, 1, 2].forEach(function (p) { newSession(s, p, 'worker-a') }); s.group = 'ACTIVE' } },
        { from: 'broker', to: 'a', kind: 'res', call: '3 assignments: p0→s4 · p1→s5 · p2→s6',
          apply: function (s) { assignFromBroker(s, 'worker-a') } },
        { from: 'a', to: 'broker', kind: 'req', call: 'listen(s4)', dt: 1, apply: function (s) { beat(s, 's4') } },
        { from: 'broker', to: 'a', kind: 'res', call: '4 messages · offsets 1–4',
          say: 'The same batch again: delivery is at-least-once.',
          apply: function (s) { s.a.batch = 'p0 · offsets 1–4 (redelivered)' } }
      ]
    },
    {
      id: 'conn', name: 'Connection age', start: joined,
      steps: [
        { from: 'a', to: 'broker', kind: 'req', call: 'open listen stream (secret ✓)',
          say: 'The client secret is checked once, when the call opens, not on every heartbeat.' },
        { from: 'broker', to: 'broker', kind: 'self', call: 'tenant regenerates the client secret', dt: 600,
          say: 'New calls with the old secret are refused from now on, but the stream that is already open keeps working.',
          apply: function (s) { s.a.secret = 'revoked'; beatAll(s, 'worker-a') } },
        { from: 'a', to: 'broker', kind: 'req', call: 'listen(s1) on the open stream', dt: 1, apply: function (s) { beat(s, 's1') } },
        { from: 'broker', to: 'a', kind: 'res', call: '4 messages · offsets 1–4', apply: function (s) { s.a.batch = 'p0 · offsets 1–4' } },
        { from: 'broker', to: 'a', kind: 'err', call: 'GOAWAY: connection is 1 h old', dt: 2999,
          say: 'worker-a kept heartbeating all along. At <code>GRPC_MAX_CONNECTION_AGE</code> the broker asks it to reconnect, and gives open calls a 1 minute grace.',
          apply: function (s) { beatAll(s, 'worker-a'); s.a.conn = 'closing (grace)' } },
        { from: 'broker', to: 'a', kind: 'err', call: 'UNAVAILABLE: stream closed', dt: 60,
          apply: function (s) { beatAll(s, 'worker-a'); s.a.conn = 'closed'; s.a.batch = 'stream ended' } },
        { from: 'a', to: 'broker', kind: 'req', call: 'reconnect: open stream (old secret)' },
        { from: 'broker', to: 'a', kind: 'err', call: 'UNAUTHENTICATED: invalid client secret',
          say: 'The revoked secret stops working within about an hour and a minute of being regenerated.' },
        { from: 'a', to: 'broker', kind: 'req', call: 'open listen stream (new secret)',
          apply: function (s) { s.a.secret = 'current'; s.a.conn = 'open' } },
        { from: 'a', to: 'broker', kind: 'req', call: 'listen(s1)', dt: 1, apply: function (s) { beat(s, 's1') } },
        { from: 'broker', to: 'a', kind: 'res', call: '4 messages · offsets 1–4',
          say: 'Sessions live in the broker, not on the connection, so s1 carries on unchanged.',
          apply: function (s) { s.a.batch = 'p0 · offsets 1–4' } }
      ]
    }
  ]

  // ---------------------------------------------------------------- DOM
  var NAME = { a: 'worker-a', broker: 'Broker', b: 'worker-b' }
  var ICON = {
    restart: '<svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M3 12a9 9 0 1 0 3-6.7"/><path d="M3 4v5h5"/></svg>',
    back: '<svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M15 6l-6 6 6 6"/></svg>',
    next: '<svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M9 6l6 6-6 6"/></svg>',
    play: '<svg width="14" height="14" viewBox="0 0 24 24" fill="currentColor" aria-hidden="true"><path d="M7 4.5v15l12-7.5z"/></svg>',
    pause: '<svg width="14" height="14" viewBox="0 0 24 24" fill="currentColor" aria-hidden="true"><path d="M6 4h4v16H6zM14 4h4v16h-4z"/></svg>'
  }

  root.innerHTML =
    '<div class="sim-bar">' +
      '<label class="sim-pick">Scenario <select></select></label>' +
      '<span class="sim-meta" aria-live="off"></span>' +
      '<div class="sim-buttons">' +
        '<button type="button" class="sim-btn" data-act="restart" aria-label="Restart scenario" title="Restart">' + ICON.restart + '</button>' +
        '<button type="button" class="sim-btn" data-act="back" aria-label="Previous step" title="Previous step">' + ICON.back + '</button>' +
        '<button type="button" class="sim-btn primary" data-act="next" aria-label="Next step" title="Next step">' + ICON.next + '</button>' +
        '<button type="button" class="sim-btn" data-act="play" aria-label="Play" title="Play" aria-pressed="false">' + ICON.play + '</button>' +
      '</div>' +
    '</div>' +
    '<div class="sim-body">' +
      '<ol class="sim-steps" aria-label="Steps"></ol>' +
      '<div class="sim-main">' +
        '<div class="sim-stage"></div>' +
        '<p class="sim-say" aria-live="polite"></p>' +
        '<div class="sim-state"></div>' +
      '</div>' +
    '</div>'

  var select = root.querySelector('select')
  var metaEl = root.querySelector('.sim-meta')
  var stepsEl = root.querySelector('.sim-steps')
  var stageEl = root.querySelector('.sim-stage')
  var sayEl = root.querySelector('.sim-say')
  var stateEl = root.querySelector('.sim-state')
  var playBtn = root.querySelector('[data-act="play"]')

  var current = SCENARIOS[0]
  var index = -1          // -1: before the first step
  var timer = null
  var prevText = {}

  SCENARIOS.forEach(function (sc, i) {
    var o = document.createElement('option')
    o.value = i
    o.textContent = sc.name
    select.appendChild(o)
  })
  select.addEventListener('change', function () { choose(SCENARIOS[+select.value]) })

  function stateAt(i) {
    var s = current.start()
    for (var k = 0; k <= i; k++) {
      var st = current.steps[k]
      s.t += st.dt || 0
      if (st.apply) st.apply(s)
    }
    return s
  }

  function fmtTime(t) {
    if (t < 60) return t + ' s'
    if (t < 3600) return Math.floor(t / 60) + ' m' + (t % 60 ? ' ' + (t % 60) + ' s' : '')
    return Math.floor(t / 3600) + ' h ' + (Math.floor(t / 60) % 60) + ' m'
  }
  function esc(x) { return String(x).replace(/&/g, '&amp;').replace(/</g, '&lt;') }

  // ---------------------------------------------------------------- rendering
  function stageHtml(step) {
    if (!step) return '<p class="sim-hint">Press <b>Next</b> to send the first call.</p>'
    var node = function (k) { return '<span class="sim-node' + (k === 'broker' ? ' broker' : '') + '">' + NAME[k] + '</span>' }
    if (step.kind === 'self') {
      return '<div class="sim-wire self">' + node(step.from) +
        '<span class="sim-work"><span class="sim-spin" aria-hidden="true"></span>' + esc(step.call) + '</span></div>'
    }
    // The broker always sits on the right; the arrow points the way the message travels
    var other = step.from === 'broker' ? step.to : step.from
    var leftward = step.from === 'broker'
    return '<div class="sim-wire">' + node(other) +
      '<span class="sim-arrow ' + step.kind + (leftward ? ' left' : '') + '">' +
        '<span class="sim-label">' + esc(step.call) + '</span>' +
        '<span class="sim-line"><span class="sim-dot"></span></span>' +
      '</span>' + node('broker') + '</div>'
  }

  function kv(key, label, value, tone) {
    return '<dt>' + label + '</dt><dd data-k="' + key + '"' + (tone ? ' class="' + tone + '"' : '') + '>' + value + '</dd>'
  }
  function assignText(c) {
    var parts = Object.keys(c.assign).sort().map(function (p) { return 'p' + p + '→' + c.assign[p] })
    return parts.length ? parts.join(' ') : 'none'
  }

  function stateHtml(s) {
    var left = kv('a.assign', 'worker-a', assignText(s.a)) + kv('a.batch', 'its last batch', s.a.batch)
    if (current.id === 'conn') {
      left += kv('a.conn', 'connection', s.a.conn, s.a.conn === 'open' ? '' : 'sim-warn')
      left += kv('a.secret', 'its secret', s.a.secret, s.a.secret === 'current' ? '' : 'sim-bad')
    }
    left += s.b.on
      ? kv('b.assign', 'worker-b', assignText(s.b)) + kv('b.batch', 'its last batch', s.b.batch)
      : kv('b.assign', 'worker-b', 'not running', 'sim-muted')

    var sessions = s.sessions.slice().sort(function (x, y) { return x.p - y.p }).map(function (x) {
      var age = s.t - x.last
      var tone = age >= TIMEOUT ? 'sim-bad' : age >= TIMEOUT - 60 ? 'sim-warn' : ''
      var when = age >= TIMEOUT ? 'expired' : age === 0 ? 'just now' : fmtTime(age) + ' ago'
      return '<span class="' + tone + '">' + x.id + ' p' + x.p + ' · ' + when + '</span>'
    }).join('')
    var offsets = [0, 1, 2].map(function (p) { return 'p' + p + ' ' + s.committed[p] + '/' + s.latest[p] }).join(' · ')
    var right = kv('group', 'group', s.group) +
      kv('sessions', 'sessions', sessions || 'none', sessions ? 'sim-lines' : 'sim-muted') +
      kv('offsets', 'committed / newest', offsets)

    return '<dl>' + left + '</dl><dl>' + right + '</dl>'
  }

  function render(animate) {
    var step = index >= 0 ? current.steps[index] : null
    var s = stateAt(index)

    stageEl.innerHTML = stageHtml(step)
    if (animate && !reduceMotion) stageEl.classList.add('go'); else stageEl.classList.remove('go')
    stateEl.innerHTML = stateHtml(s)

    // Highlight what changed since the previous step
    var now = {}
    stateEl.querySelectorAll('[data-k]').forEach(function (n) {
      var k = n.getAttribute('data-k')
      now[k] = n.textContent
      if (animate && prevText[k] !== undefined && prevText[k] !== now[k]) n.classList.add('sim-changed')
    })
    prevText = now

    sayEl.innerHTML = step
      ? (step.say || NAME[step.from] + (step.kind === 'self' ? ': ' : ' → ' + NAME[step.to] + ': ') + '<code>' + esc(step.call) + '</code>')
      : '<b>' + current.name + '</b>: ' + current.steps.length + ' steps. Press Next, or Play to run it.'
    metaEl.textContent = (index + 1) + ' / ' + current.steps.length + ' · t = ' + fmtTime(s.t)

    root.querySelector('[data-act="back"]').disabled = index < 0
    root.querySelector('[data-act="next"]').disabled = index >= current.steps.length - 1
    stepsEl.querySelectorAll('li').forEach(function (li, i) {
      li.className = i === index ? 'now' : i > index ? 'later' : 'done'
      var b = li.querySelector('button')
      if (i === index) b.setAttribute('aria-current', 'step'); else b.removeAttribute('aria-current')
    })
    var cur = stepsEl.querySelector('li.now')
    if (cur && animate) {
      var top = cur.offsetTop - stepsEl.offsetTop
      if (top < stepsEl.scrollTop || top > stepsEl.scrollTop + stepsEl.clientHeight - cur.offsetHeight) stepsEl.scrollTop = top - 8
    }
    if (index >= current.steps.length - 1) stop()
  }

  function buildSteps() {
    stepsEl.innerHTML = ''
    current.steps.forEach(function (st, i) {
      var li = document.createElement('li')
      var b = document.createElement('button')
      b.type = 'button'
      b.innerHTML = '<span class="sim-kind ' + st.kind + '" aria-hidden="true"></span>' +
        '<span class="sim-who">' + (st.kind === 'self' ? NAME[st.from] : NAME[st.from] + ' → ' + NAME[st.to]) + '</span>' +
        '<span class="sim-what">' + esc(st.call) + '</span>'
      b.addEventListener('click', function () { stop(); index = i; prevText = {}; render(false) })
      li.appendChild(b)
      stepsEl.appendChild(li)
    })
    stepsEl.scrollTop = 0
  }

  function choose(sc) {
    stop()
    current = sc
    index = -1
    prevText = {}
    select.value = SCENARIOS.indexOf(sc)
    buildSteps()
    render(false)
  }

  function next() { if (index < current.steps.length - 1) { index++; render(true) } }
  function setPlay(on) {
    playBtn.setAttribute('aria-pressed', on ? 'true' : 'false')
    playBtn.setAttribute('aria-label', on ? 'Pause' : 'Play')
    playBtn.title = on ? 'Pause' : 'Play'
    playBtn.innerHTML = on ? ICON.pause : ICON.play
  }
  function stop() {
    if (timer) clearInterval(timer)
    timer = null
    setPlay(false)
  }
  function play() {
    if (timer) return stop()
    if (index >= current.steps.length - 1) { index = -1; prevText = {}; render(false) }
    setPlay(true)
    next()
    timer = setInterval(next, 2600)
  }

  root.querySelector('.sim-buttons').addEventListener('click', function (e) {
    var btn = e.target.closest('button')
    var act = btn && btn.getAttribute('data-act')
    if (act === 'next') { stop(); next() }
    else if (act === 'back') { stop(); if (index >= 0) { index--; render(false) } }
    else if (act === 'restart') { stop(); index = -1; prevText = {}; render(false) }
    else if (act === 'play') play()
  })

  choose(SCENARIOS[0])
})()
