const express   = require("express")
const http      = require("http")
const WebSocket = require("ws")
const path      = require("path")
const cors      = require("cors")

// node index.js {PUERTO} {URL_NGROK}
const PORT   = process.argv[2] || 3000
const MY_URL = process.argv[3] || `http://localhost:${PORT}`

// Identidad
const NOMBRE   = process.env.NOMBRE || "jose"
const CODIGO   = process.env.CODIGO || "55223006"
const MY_ID    = `coordinator-${NOMBRE}-${CODIGO}`
const PRIORITY = 11000
/*Math.floor(Math.random() * 1000)*/

// Tiempos segun spec
const PING_INTERVAL  = 2000
const PING_TIMEOUT   = 5000
const PING_RETRIES   = 3
const PULSE_TIMEOUT  = 8000
const CHECK_INTERVAL = 2000

// Estado
let workers       = {}
let peers         = {}
let leader        = null
let isLeader      = false
let totalTimeouts = 0
let taskRobin     = {}

// Logs
const systemLogs = []
const errorLogs  = []
function log(msg, isError = false) {
  const ts = new Date().toLocaleTimeString()
  const e  = { timestamp: ts, message: msg }
  systemLogs.unshift(e)
  if (isError) errorLogs.unshift(e)
  if (systemLogs.length > 60) systemLogs.pop()
  if (errorLogs.length  > 60) errorLogs.pop()
  console.log(`[${ts}] ${msg}`)
}

function pkt(type, data = {}) { return JSON.stringify({ type, data }) }
function send(ws, type, data = {}) {
  if (ws && ws.readyState === WebSocket.OPEN) ws.send(pkt(type, data))
}

// Replicar workers a todos los peers (backups)
function replicateWorkers() {
  broadcastToPeers("sync-workers", { workers: Object.values(workers) })
}

// HTTP + Express
const app    = express()
const server = http.createServer(app)
app.use(cors())
app.use(express.json())
app.use(express.static(path.join(__dirname, "public")))
app.get("/state", (req, res) => res.json(getState()))

const wss = new WebSocket.Server({ server })

wss.on("connection", (ws, req) => {
  ws.on("message", raw => {
    let m
    try { m = JSON.parse(raw) } catch {
      return send(ws, "error", { message: "JSON invalido" })
    }

    const type = m.type
    const data = m.data || {}

    switch (type) {
      case "hello":            handleHello(ws, data);       break
      case "welcome":          handleWelcome(ws, data);     break
      case "ping":             send(ws, "pong", { message: "pong de tan" }); break
      case "pong":             handlePong(ws);               break
      case "leader-announce":  handleLeaderAnnounce(data);  break
      case "sync-workers":     handleSyncWorkers(data);     break
      case "register":         handleRegister(ws, data);    break
      case "pulse":            handlePulse(ws, data);       break
      case "task-result":      handleTaskResult(data);      break
      case "get_dashboard_data": send(ws, "dashboard_data", getState()); break
      case "ui_connect_peer":  if (data.url) connectToPeer(data.url); break
      case "ui_assign_task":   handleAssignTask(data);      break
      case "ui_force_sync":
        broadcastToPeers("leader-announce", {
          leaderId:  leader ? leader.id  : MY_ID,
          leaderUrl: leader ? leader.url : MY_URL,
          priority:  leader ? leader.priority : PRIORITY
        })
        replicateWorkers()
        break
      default:
        send(ws, "error", { message: `Tipo desconocido: ${type}` })
    }
  })

  ws.on("close", () => {
    const pid = ws._peerId
    if (!pid) return
    log("Peer " + pid + " cerro conexion")
    if (peers[pid]) delete peers[pid]
    if (leader && leader.id === pid) {
      log("Lider caido por cierre. Iniciando eleccion...")
      leader   = null
      isLeader = false
      workers  = {}
      announceMyself()
    }
    broadcastDashboard()
  })
})

// ── Coordinator <-> Coordinator ───────────────────────────────────────────────

function handleHello(ws, data) {
  const { id, url } = data
  if (!id || !url) return send(ws, "error", { message: "hello sin id/url" })

  log(`Hello de ${id}`)

  peers[id] = { id, url, ws, lastPong: Date.now(), missedPings: 0 }
  ws._peerId = id
  startPingPong(ws)

  send(ws, "welcome", {
    id: MY_ID,
    knownPeers: Object.values(peers)
      .filter(p => p.id !== id)
      .map(p => ({ id: p.id, url: p.url })),
    leader: leader || null
  })

  if (leader) {
    send(ws, "leader-announce", {
      leaderId:  leader.id,
      leaderUrl: leader.url,
      priority:  leader.priority
    })
  }

  // Mandar estado actual de workers al nuevo peer
  send(ws, "sync-workers", { workers: Object.values(workers) })

  broadcastDashboard()
}

function handleWelcome(ws, data) {
  const { id, knownPeers = [], leader: theirLeader } = data
  log(`Welcome de ${id}`)

  // Migrar peer de clave temporal (url) a clave por ID
  const tempEntry = Object.entries(peers).find(([k, p]) => p.ws === ws)
  if (tempEntry) {
    const [tempKey, tempPeer] = tempEntry
    if (tempKey !== id) {
      peers[id] = { ...tempPeer, id }
      delete peers[tempKey]
    }
  } else if (!peers[id]) {
    peers[id] = { id, url: "", ws, lastPong: Date.now(), missedPings: 0 }
  }

  if (peers[id]) {
    peers[id].lastPong    = Date.now()
    peers[id].missedPings = 0
    ws._peerId = id
  }

  // Conectar a peers nuevos
  knownPeers.forEach(p => {
    if (p.id !== MY_ID && !peers[p.id]) connectToPeer(p.url)
  })

  if (theirLeader) handleLeaderAnnounce(theirLeader)

  broadcastDashboard()
}

function handlePong(ws) {
  let peer = ws._peerId ? peers[ws._peerId] : null
  if (!peer) peer = Object.values(peers).find(p => p.ws === ws)
  if (peer) {
    peer.lastPong    = Date.now()
    peer.missedPings = 0
  }
}

function handleLeaderAnnounce(data) {
  const { leaderId, leaderUrl, priority } = data
  if (!leaderId || priority === undefined) return

  if (!leader || priority > leader.priority || (leader && leader.id === MY_ID && !isLeader)) {
    leader   = { id: leaderId, url: leaderUrl, priority }
    isLeader = (leaderId === MY_ID)
    log(`Nuevo lider: ${leaderId} (prioridad ${priority})`)
    broadcastToPeers("leader-announce", { leaderId, leaderUrl, priority })
    broadcastDashboard()
  }
}

// Recibo workers replicados del lider
function handleSyncWorkers(data) {
  if (!data.workers || isLeader) return
  // Merge — no sobreescribir workers mas recientes
  data.workers.forEach(w => {
    if (!workers[w.id] || workers[w.id].lastPulse < w.lastPulse) {
      workers[w.id] = w
    }
  })
  log(`Workers sincronizados: ${data.workers.length}`)
  broadcastDashboard()
}

function connectToPeer(url) {
  if (!url) return
  url = url.replace(/\/$/, "")
  if (url === MY_URL) return

  const already = Object.values(peers).find(p => p.url === url)
  if (already && already.ws && already.ws.readyState === WebSocket.OPEN) return

  log(`Conectando a peer: ${url}`)
  const wsUrl = url.replace(/^https/, "wss").replace(/^http/, "ws")

  let client
  try { client = new WebSocket(wsUrl) } catch { return }

  // Peer provisional por URL
  peers[url] = { id: null, url, ws: client, lastPong: Date.now(), missedPings: 0 }

  client.on("open", () => {
    client.send(pkt("hello", { id: MY_ID, url: MY_URL }))
    client.send(pkt("leader-announce", { leaderId: MY_ID, leaderUrl: MY_URL, priority: PRIORITY }))
    startPingPong(client)
  })

  client.on("message", raw => {
    let m; try { m = JSON.parse(raw) } catch { return }
    const type = m.type
    const data = m.data || {}

    if      (type === "welcome")         handleWelcome(client, data)
    else if (type === "ping")            send(client, "pong", { message: "pong de tan" })
    else if (type === "pong")            handlePong(client)
    else if (type === "leader-announce") handleLeaderAnnounce(data)
    else if (type === "sync-workers")    handleSyncWorkers(data)
  })

  client.on("close", () => {
    const p = Object.values(peers).find(p => p.ws === client)
    if (p) { p.ws = null; log(`Conexion con ${p.id || url} cerrada`) }
    broadcastDashboard()
  })

  client.on("error", err => {
    log(`Error con ${url}: ${err.message}`, true)
    const p = Object.values(peers).find(p => p.ws === client)
    if (p && !p.id) delete peers[url]
  })
}

function startPingPong(ws) {
  const timer = setInterval(() => {
    if (ws.readyState !== WebSocket.OPEN) { clearInterval(timer); return }

    const peer = Object.values(peers).find(p => p.ws === ws)
    if (!peer) { clearInterval(timer); return }

    const sinceLastPong = Date.now() - (peer.lastPong || 0)
    if (sinceLastPong > PING_TIMEOUT) {
      peer.missedPings = (peer.missedPings || 0) + 1
    }

    if (peer.missedPings >= PING_RETRIES) {
      log(`Peer ${peer.id || peer.url} no responde. Eliminando.`, true)
      clearInterval(timer)
      const pid  = peer.id
      const purl = peer.url

      if (pid && peers[pid])   delete peers[pid]
      else if (peers[purl])    delete peers[purl]

      ws.terminate()

      // Si el peer caido era el lider (por id o porque leader era null tras caida)
      const eraLider = leader && (leader.id === pid || leader.id === null)
      if (eraLider) {
        log("Lider caido. Iniciando eleccion...")
        leader   = null
        isLeader = false
        workers  = {}
        announceMyself()
      }
      broadcastDashboard()
      return
    }

    send(ws, "ping", { message: "ping de tin" })
  }, PING_INTERVAL)
}

function announceMyself() {
  const payload = { leaderId: MY_ID, leaderUrl: MY_URL, priority: PRIORITY }
  handleLeaderAnnounce(payload)
  broadcastToPeers("leader-announce", payload)
  log(`Me postulo como lider (prioridad ${PRIORITY})`)
}

function broadcastToPeers(type, data) {
  Object.values(peers).forEach(p => {
    if (p.ws && p.ws.readyState === WebSocket.OPEN) send(p.ws, type, data)
  })
}

// ── Worker Handlers ───────────────────────────────────────────────────────────

function handleRegister(ws, data) {
  const { id, url, capabilities = [] } = data
  if (!id || !url) return send(ws, "error", { message: "register: faltan id o url" })

  if (!isLeader) {
    return send(ws, "redirect", {
      leaderId:  leader ? leader.id  : null,
      leaderUrl: leader ? leader.url : null,
      priority:  leader ? leader.priority : null
    })
  }

  ws._workerId = id
  workers[id]  = { id, url, capabilities, lastPulse: Date.now(), load: 0, registeredAt: new Date().toLocaleTimeString() }
  log(`Worker registrado: ${id} caps: [${capabilities.join(", ")}]`)

  const toWss = u => u.replace(/^https/, 'wss').replace(/^http/, 'ws')
  send(ws, "register", {
    ok: true,
    id,
    coordinators: [
      { id: MY_ID, url: toWss(MY_URL) },
      ...Object.values(peers).filter(p => p.id).map(p => ({ id: p.id, url: toWss(p.url) }))
    ]
  })

  // Replicar a todos los backups
  replicateWorkers()
  broadcastDashboard()
}

function handlePulse(ws, data) {
  const { id, load = 0 } = data
  if (!id) return send(ws, "error", { message: "pulse sin id" })

  if (!isLeader) {
    return send(ws, "redirect", {
      leaderId:  leader ? leader.id  : null,
      leaderUrl: leader ? leader.url : null,
      priority:  leader ? leader.priority : null
    })
  }

  if (!workers[id]) return send(ws, "error", { message: "worker no registrado" })

  workers[id].lastPulse = Date.now()
  workers[id].load      = load
  send(ws, "pulse", { ok: true, id })

  // Replicar a backups en cada pulse
  replicateWorkers()
}

// Almacenar resultados de tareas para mostrar en dashboard
const taskResults = []

function handleTaskResult(data) {
  const { taskId, status, result, error } = data
  const entry = { taskId, status, result: result || null, error: error || null, ts: new Date().toLocaleTimeString() }
  taskResults.unshift(entry)
  if (taskResults.length > 30) taskResults.pop()
  if (status === "ok") log("Task " + taskId + " completada")
  else log("Task " + taskId + " fallo: " + error, true)
  broadcastDashboard()
}

// ── Asignacion round-robin por capability ─────────────────────────────────────

function handleAssignTask(data) {
  const { capability, payload } = data
  if (!capability) return

  const available = Object.values(workers).filter(w =>
    w.capabilities.includes(capability) &&
    (Date.now() - w.lastPulse) < PULSE_TIMEOUT
  )

  if (available.length === 0) {
    log(`No hay workers con capability: ${capability}`, true)
    return
  }

  if (taskRobin[capability] === undefined) taskRobin[capability] = 0
  const idx    = taskRobin[capability] % available.length
  const target = available[idx]
  taskRobin[capability] = idx + 1

  const taskId = `task-${Date.now()}`
  log(`Asignando ${taskId} a ${target.id} (turno ${idx + 1}/${available.length})`)

  wss.clients.forEach(client => {
    if (client._workerId === target.id && client.readyState === WebSocket.OPEN) {
      send(client, "task-assign", { taskId, type: capability, payload })
    }
  })

  broadcastDashboard()
}

// ── Monitor de workers ────────────────────────────────────────────────────────

setInterval(() => {
  if (!isLeader) return
  const now = Date.now()
  let changed = false
  for (const id in workers) {
    if (now - workers[id].lastPulse > PULSE_TIMEOUT) {
      log(`Worker ${id} eliminado por timeout`, true)
      delete workers[id]
      totalTimeouts++
      changed = true
    }
  }
  if (changed) {
    replicateWorkers()
    broadcastDashboard()
  }
}, CHECK_INTERVAL)

// ── Dashboard ─────────────────────────────────────────────────────────────────

function broadcastDashboard() {
  const state = getState()
  wss.clients.forEach(client => {
    if (client.readyState === WebSocket.OPEN) send(client, "dashboard_data", state)
  })
}

function getState() {
  return {
    myId:     MY_ID,
    myUrl:    MY_URL,
    priority: PRIORITY,
    isLeader,
    leader,
    workers:  Object.values(workers),
    peers:    Object.values(peers)
      .filter(p => p.id)
      .map(p => ({
        id:    p.id,
        url:   p.url,
        alive: p.ws && p.ws.readyState === WebSocket.OPEN
      })),
    metrics:  { totalWorkers: Object.keys(workers).length, totalTimeouts },
    logs:        systemLogs,
    errors:      errorLogs,
    taskResults: taskResults
  }
}

// ── Arranque ──────────────────────────────────────────────────────────────────

server.listen(PORT, () => {
  log(`Coordinator ${MY_ID} en puerto ${PORT}`)
  log(`URL publica: ${MY_URL}`)
  log(`Prioridad: ${PRIORITY}`)
  setTimeout(announceMyself, 500)
})