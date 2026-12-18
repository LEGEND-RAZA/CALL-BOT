import makeWASocket, {
  useMultiFileAuthState,
  DisconnectReason,
  Browsers,
  fetchLatestWaWebVersion,
  makeCacheableSignalKeyStore,
  VoipClient
} from 'kurosaki-baileys'

import pino from 'pino'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import crypto from 'node:crypto'
import ffmpegStatic from 'ffmpeg-static'

import {
  ensureDb,
  getSessionFromDb,
  putSessionToDb,
  saveCallHistory,
  updateCallHistory,
  getRecentCallHistory
} from './db.js'

/* FFmpeg for WASM VoIP + yt-dlp */
if (ffmpegStatic) {
  process.env.FFMPEG_PATH = ffmpegStatic
  const ffmpegDir = path.dirname(ffmpegStatic)
  process.env.PATH = `${ffmpegDir}${path.delimiter}${process.env.PATH || ''}`
}

/* Optional manual GC if --expose-gc is enabled */
if (typeof global.gc === 'function') {
  setInterval(() => { try { global.gc() } catch {} }, 60_000).unref?.()
}

const logger = pino({ level: process.env.LOG_LEVEL || 'silent' })

const PREFIX = process.env.PREFIX || '.'
const OWNER_NUMBER = (process.env.OWNER_NUMBER || '').replace(/\D/g, '')
const SESSION_ID = (process.env.SESSION_ID || '').trim()
const PAIR_SERVER_URL = (process.env.PAIR_SERVER_URL || '').replace(/\/+$/, '')
const SESSION_DIR = process.env.SESSION_DIR || './session'
const SESSION_URL = SESSION_ID && PAIR_SERVER_URL
  ? `${PAIR_SERVER_URL}/api/session/${encodeURIComponent(SESSION_ID)}`
  : ''
const SYNC_MINUTES = Number(process.env.SESSION_SYNC_MINUTES) || 10
const CALL_DURATION_MS = Number(process.env.CALL_DURATION_MS) || 5 * 60 * 1000

const CREDS_FILE = path.join(SESSION_DIR, 'creds.json')
const SONGS_DIR = path.join(process.cwd(), 'songs')
if (!fs.existsSync(SONGS_DIR)) fs.mkdirSync(SONGS_DIR, { recursive: true })

const sleep = ms => new Promise(r => setTimeout(r, ms))

let sock = null
let voipClient = null
let activeCall = null
let activeHistoryId = null

let connecting = false
let halted = false
let reconnectTimer = null
let syncTimer = null
let lastSig = ''
let forceRestore = false

let reconnectAttempts = 0
let replacedRetries = 0
let badSessionRetries = 0

/* =========================================================
   SOCKET CLEANUP
========================================================= */

function disposeSocket() {
  try { voipClient?.endCall?.() } catch {}
  try { voipClient?.destroy?.() } catch {}
  try { activeCall?.end?.() } catch {}
  try { sock?.ev?.removeAllListeners() } catch {}
  try { sock?.ws?.close?.() } catch {}
  try { sock?.end?.(new Error('Disposed')) } catch {}

  voipClient = null
  activeCall = null
  sock = null

  if (activeHistoryId) {
    updateCallHistory(activeHistoryId, 'interrupted').catch(() => {})
    activeHistoryId = null
  }
}

/* =========================================================
   SESSION RESTORE / SYNC
========================================================= */

function validCredsBuffer(buffer) {
  try {
    return Boolean(JSON.parse(buffer.toString('utf8'))?.me?.id)
  } catch {
    return false
  }
}

function validCredsAt(file) {
  try {
    return validCredsBuffer(fs.readFileSync(file))
  } catch {
    return false
  }
}

function writeFilesToLocal(files) {
  const tmp = `${SESSION_DIR}.tmp`
  fs.rmSync(tmp, { recursive: true, force: true })
  fs.mkdirSync(tmp, { recursive: true })

  let count = 0
  for (const [name, b64] of Object.entries(files)) {
    const safeName = path.basename(name)
    if (typeof b64 !== 'string' || !safeName || safeName === '.' || safeName === '..') continue
    fs.writeFileSync(path.join(tmp, safeName), Buffer.from(b64, 'base64'))
    count++
  }

  if (!count || !validCredsAt(path.join(tmp, 'creds.json'))) {
    fs.rmSync(tmp, { recursive: true, force: true })
    throw new Error('Downloaded session is incomplete')
  }

  fs.rmSync(SESSION_DIR, { recursive: true, force: true })
  fs.renameSync(tmp, SESSION_DIR)
  return count
}

async function restoreSession(force = false) {
  if (!force && validCredsAt(CREDS_FILE)) {
    console.log('[SESSION] Using local session.')
    return true
  }
  if (!SESSION_ID) {
    console.error('[SESSION] SESSION_ID missing in env.')
    return false
  }

  try {
    console.log('[SESSION] Trying MySQL restore for', SESSION_ID.slice(0, 14) + '…')
    const row = await getSessionFromDb(SESSION_ID)
    if (row?.files) {
      const count = writeFilesToLocal(row.files)
      console.log(`[SESSION] Restored ${count} files from MySQL.`)
      return true
    }
    console.warn('[SESSION] Token not in MySQL. Trying pair server HTTP…')
  } catch (err) {
    console.error('[SESSION] MySQL restore failed:', err?.message || err)
  }

  if (SESSION_URL) {
    try {
      console.log('[SESSION] Trying pair server HTTP restore…')
      const res = await fetch(SESSION_URL, { signal: AbortSignal.timeout(60000) })
      const data = await res.json().catch(() => ({}))
      if (res.ok && data.files) {
        const count = writeFilesToLocal(data.files)
        console.log(`[SESSION] Restored ${count} files from pair server.`)
        return true
      }
      console.error(`[SESSION] Pair server responded ${res.status}: ${data.error || ''}`)
    } catch (err) {
      console.error('[SESSION] HTTP restore failed:', err?.message || err)
    }
  }

  return false
}

async function listSessionFiles() {
  if (!fs.existsSync(SESSION_DIR)) return []
  const names = (await fs.promises.readdir(SESSION_DIR)).sort()
  const list = []
  for (const name of names) {
    try {
      const stat = await fs.promises.stat(path.join(SESSION_DIR, name))
      if (stat.isFile()) list.push({ name, size: stat.size, mtime: stat.mtimeMs })
    } catch {}
  }
  return list
}

function getBotNumberFromCreds() {
  try {
    const creds = JSON.parse(fs.readFileSync(CREDS_FILE, 'utf8'))
    const id = creds?.me?.id || ''
    return String(id).split(':')[0].split('@')[0].replace(/\D/g, '')
  } catch {
    return ''
  }
}

async function doSyncSession() {
  if (!SESSION_ID || !validCredsAt(CREDS_FILE)) return

  const list = await listSessionFiles()
  if (!list.length) return

  const sig = crypto.createHash('md5')
    .update(list.map(f => `${f.name}:${f.size}:${f.mtime}`).join('|'))
    .digest('hex')
  if (sig === lastSig) return

  const credsBuffer = await fs.promises.readFile(CREDS_FILE)
  if (!validCredsBuffer(credsBuffer)) return

  const files = { 'creds.json': credsBuffer.toString('base64') }
  for (const { name } of list) {
    if (name === 'creds.json') continue
    try {
      const buffer = await fs.promises.readFile(path.join(SESSION_DIR, name))
      files[name] = buffer.toString('base64')
    } catch {}
  }

  const number = getBotNumberFromCreds()
  if (!number) {
    console.error('[SYNC] Could not read bot number from creds.json')
    return
  }

  const preferMysql = Boolean(process.env.SESSION_SECRET)

  const tryMysql = async () => {
    await putSessionToDb({ token: SESSION_ID, number, version: 1, files })
    lastSig = sig
    console.log(`[SYNC] Session pushed to MySQL (${Object.keys(files).length} files)`)
  }

  const tryHttp = async () => {
    if (!SESSION_URL) throw new Error('No SESSION_URL')
    const res = await fetch(SESSION_URL, {
      method: 'PUT',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ files }),
      signal: AbortSignal.timeout(60000)
    })
    if (!res.ok) throw new Error(`HTTP ${res.status}`)
    lastSig = sig
    console.log('[SYNC] Session pushed via HTTP PUT')
  }

  if (preferMysql) {
    try { await tryMysql(); return } catch (e) { console.error('[SYNC] MySQL failed:', e.message) }
    try { await tryHttp(); return } catch (e) { console.error('[SYNC] HTTP failed:', e.message) }
  } else {
    try { await tryHttp(); return } catch (e) { console.error('[SYNC] HTTP failed:', e.message) }
    try { await tryMysql(); return } catch (e) { console.error('[SYNC] MySQL failed:', e.message) }
  }
}

function startSessionSync() {
  if (syncTimer) return
  setTimeout(() => doSyncSession().catch(() => {}), 60_000)
  syncTimer = setInterval(() => doSyncSession().catch(() => {}), SYNC_MINUTES * 60_000)
}

/* =========================================================
   HELPERS
========================================================= */

function toJid(input) {
  const raw = String(input || '').trim()
  if (!raw) return ''
  if (raw.endsWith('@s.whatsapp.net') || raw.endsWith('@lid') || raw.endsWith('@g.us')) return raw
  const digits = raw.replace(/\D/g, '')
  return digits ? `${digits}@s.whatsapp.net` : ''
}

function isOwnerMessage(msg) {
  if (msg?.key?.fromMe) return true
  if (!OWNER_NUMBER) return false

  const allowed = OWNER_NUMBER
    .split(',')
    .map(n => n.replace(/\D/g, ''))
    .filter(Boolean)

  const candidates = [
    msg?.key?.participant,
    msg?.key?.remoteJid,
    msg?.key?.participantPn,
    msg?.key?.participantAlt,
    msg?.key?.remoteJidAlt
  ].filter(Boolean)

  return candidates.some(jid => {
    const num = String(jid).split('@')[0].split(':')[0].replace(/\D/g, '')
    return allowed.includes(num)
  })
}

function getText(msg) {
  const m = msg?.message || {}
  return (
    m.conversation ||
    m.extendedTextMessage?.text ||
    m.imageMessage?.caption ||
    m.videoMessage?.caption ||
    ''
  ).trim()
}

async function send(chatJid, text) {
  if (!sock || !chatJid) return
  await sock.sendMessage(chatJid, { text }).catch(() => {})
}

/* =========================================================
   SONG RESOLVER
========================================================= */

async function downloadYouTubeToMp3(youtubeUrl) {
  const youtubeDl = (await import('youtube-dl-exec')).default
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'call-song-'))
  const outPath = path.join(dir, 'song.mp3')

  try {
    await youtubeDl(youtubeUrl, {
      extractAudio: true,
      audioFormat: 'mp3',
      audioQuality: '0',
      output: outPath,
      noWarnings: true,
      noCheckCertificates: true,
      ffmpegLocation: ffmpegStatic ? path.dirname(ffmpegStatic) : undefined,
      maxFilesize: '60M'
    }, { timeout: 120_000 })

    let finalFile = outPath
    if (!fs.existsSync(finalFile)) {
      const mp3 = fs.readdirSync(dir).find(f => f.toLowerCase().endsWith('.mp3'))
      if (mp3) finalFile = path.join(dir, mp3)
    }
    if (!fs.existsSync(finalFile)) throw new Error('yt-dlp produced no MP3 file')

    return {
      source: finalFile,
      title: 'YouTube audio',
      cleanup: () => { try { fs.rmSync(dir, { recursive: true, force: true }) } catch {} }
    }
  } catch (err) {
    try { fs.rmSync(dir, { recursive: true, force: true }) } catch {}
    throw new Error(`YouTube download failed: ${err?.message || err}`)
  }
}

async function resolveSong(input) {
  const raw = String(input || '').trim()

  if (!raw) {
    if (process.env.SONG_URL) {
      return { source: process.env.SONG_URL, title: 'Default song', cleanup: null }
    }
    const defaultFile = path.join(SONGS_DIR, 'default.mp3')
    if (fs.existsSync(defaultFile)) {
      return { source: defaultFile, title: 'Default song', cleanup: null }
    }
    throw new Error('No song provided. Set SONG_URL or put songs/default.mp3.')
  }

  const localPath = path.isAbsolute(raw) ? raw : path.join(process.cwd(), raw)
  if (fs.existsSync(localPath) && fs.statSync(localPath).isFile()) {
    return { source: localPath, title: path.basename(localPath), cleanup: null }
  }

  if (/^https?:\/\//i.test(raw)) {
    if (/(?:youtube\.com|youtu\.be)/i.test(raw)) return await downloadYouTubeToMp3(raw)
    return { source: raw, title: raw.split('/').pop()?.split('?')[0] || 'Audio URL', cleanup: null }
  }

  try {
    const yts = (await import('yt-search')).default
    const result = await yts(raw)
    const video = result.videos?.[0]
    if (!video?.url) throw new Error('No YouTube result')
    const downloaded = await downloadYouTubeToMp3(video.url)
    return { ...downloaded, title: video.title || downloaded.title }
  } catch (err) {
    throw new Error(`Could not find/download "${raw}": ${err?.message || err}`)
  }
}

/* =========================================================
   CALL COMMANDS
========================================================= */

async function handlePlayCall(chatJid, args) {
  if (!voipClient) return send(chatJid, '❌ VoIP engine not ready yet.')
  if (activeCall) return send(chatJid, `⚠️ Call already active. Use ${PREFIX}stopcall.`)

  const targetRaw = args[0]
  if (!targetRaw) {
    return send(chatJid,
      `📞 *RAZA CALL BOT*\n\n` +
      `• ${PREFIX}playcall <number> [song/URL]\n` +
      `• ${PREFIX}callgroup <groupJid> [song/URL]\n` +
      `• ${PREFIX}stopcall\n` +
      `• ${PREFIX}callhistory\n` +
      `• ${PREFIX}ping`
    )
  }

  const targetJid = toJid(targetRaw)
  if (!targetJid) return send(chatJid, '❌ Invalid target number.')

  const songInput = args.slice(1).join(' ').trim()

  let audio
  try {
    await send(chatJid, '⏳ Preparing song...')
    audio = await resolveSong(songInput)
  } catch (err) {
    return send(chatJid, `❌ ${err.message}`)
  }

  try {
    await send(chatJid, `📞 Calling ${targetJid}...\n🎵 ${audio.title}`)
    activeHistoryId = await saveCallHistory({
      chatJid,
      targetJid,
      songTitle: audio.title,
      durationMs: CALL_DURATION_MS,
      status: 'started'
    })

    let call
    try {
      call = await voipClient.call(targetJid, {
        audio: audio.source,
        loop: true,
        durationMs: CALL_DURATION_MS
      })
    } catch (e) {
      call = await voipClient.call(targetJid, { audio: audio.source })
    }

    activeCall = call

    call.on?.('ringing', () => send(chatJid, '🔔 Ringing...'))
    call.on?.('connected', () => send(chatJid, '✅ Call connected — playing song.'))
    call.on?.('ended', reason => {
      activeCall = null
      if (audio.cleanup) audio.cleanup()
      send(chatJid, `📴 Call ended${reason ? ` (${reason})` : ''}.`)
      updateCallHistory(activeHistoryId, 'ended').catch(() => {})
      activeHistoryId = null
    })

    call.waitForEnd?.().catch(err => {
      activeCall = null
      if (audio.cleanup) audio.cleanup()
      send(chatJid, `❌ Call error: ${err?.message || err}`)
      updateCallHistory(activeHistoryId, 'failed').catch(() => {})
      activeHistoryId = null
    })
  } catch (err) {
    if (audio.cleanup) audio.cleanup()
    send(chatJid, `❌ Failed to start call: ${err?.message || err}`)
    updateCallHistory(activeHistoryId, 'failed').catch(() => {})
    activeHistoryId = null
  }
}

async function handleCallGroup(chatJid, args) {
  if (!voipClient) return send(chatJid, '❌ VoIP engine not ready yet.')
  if (activeCall) return send(chatJid, `⚠️ Call already active. Use ${PREFIX}stopcall.`)

  const groupJid = args[0]
  if (!groupJid || !groupJid.endsWith('@g.us')) {
    return send(chatJid, `⚠️ Usage: ${PREFIX}callgroup <groupJid> [song/URL]`)
  }
  if (typeof voipClient.callGroup !== 'function') {
    return send(chatJid, '❌ Group calls need kurosaki-baileys v1.0.6+.')
  }

  const songInput = args.slice(1).join(' ').trim()

  let audio
  try {
    await send(chatJid, '⏳ Preparing song...')
    audio = await resolveSong(songInput)
  } catch (err) {
    return send(chatJid, `❌ ${err.message}`)
  }

  try {
    await send(chatJid, `📞 Starting group call in ${groupJid}...\n🎵 ${audio.title}`)
    activeHistoryId = await saveCallHistory({
      chatJid,
      targetJid: groupJid,
      songTitle: audio.title,
      durationMs: CALL_DURATION_MS,
      status: 'started'
    })

    let call
    try {
      call = await voipClient.callGroup(groupJid, {
        playlist: [audio.source],
        idleGraceMs: 30_000,
        durationMs: CALL_DURATION_MS
      })
    } catch {
      call = await voipClient.callGroup(groupJid, {
        audio: audio.source,
        loop: true,
        durationMs: CALL_DURATION_MS
      })
    }

    activeCall = call

    call.on?.('connected', () => send(chatJid, '✅ Group call connected — playing song.'))
    call.on?.('ended', reason => {
      activeCall = null
      if (audio.cleanup) audio.cleanup()
      send(chatJid, `📴 Group call ended${reason ? ` (${reason})` : ''}.`)
      updateCallHistory(activeHistoryId, 'ended').catch(() => {})
      activeHistoryId = null
    })

    call.waitForEnd?.().catch(err => {
      activeCall = null
      if (audio.cleanup) audio.cleanup()
      send(chatJid, `❌ Group call error: ${err?.message || err}`)
      updateCallHistory(activeHistoryId, 'failed').catch(() => {})
      activeHistoryId = null
    })
  } catch (err) {
    if (audio.cleanup) audio.cleanup()
    send(chatJid, `❌ Failed to start group call: ${err?.message || err}`)
    updateCallHistory(activeHistoryId, 'failed').catch(() => {})
    activeHistoryId = null
  }
}

async function handleStopCall(chatJid) {
  if (!activeCall || !voipClient) return send(chatJid, 'ℹ️ No active call.')
  try {
    voipClient.endCall?.()
    activeCall.end?.()
    activeCall = null
    send(chatJid, '📴 Call stopped.')
    if (activeHistoryId) {
      updateCallHistory(activeHistoryId, 'stopped').catch(() => {})
      activeHistoryId = null
    }
  } catch (err) {
    send(chatJid, `❌ Failed to stop call: ${err?.message || err}`)
  }
}

async function handleCallHistory(chatJid) {
  const rows = await getRecentCallHistory(10)
  if (!rows.length) return send(chatJid, 'ℹ️ No call history yet.')

  const lines = rows.map((r, i) => {
    const dur = r.duration_ms ? `${Math.round(r.duration_ms / 1000)}s` : '—'
    return `${i + 1}. ${r.target_jid}\n   🎵 ${r.song_title || '—'}\n   ⏱️ ${dur} · ${r.status}`
  })
  send(chatJid, `📞 *Last ${rows.length} calls:*\n\n${lines.join('\n')}`)
}

/* =========================================================
   WHATSAPP CONNECTION
========================================================= */

function nextRetryDelay() {
  reconnectAttempts++
  return Math.min(5000 * 2 ** (reconnectAttempts - 1), 60000)
}

function scheduleReconnect(delayMs, reason) {
  if (halted) return
  console.log(`[WA] ${reason} Reconnecting in ${Math.round(delayMs / 1000)}s...`)
  clearTimeout(reconnectTimer)
  reconnectTimer = setTimeout(() => {
    reconnectTimer = null
    connect().catch(err => console.error('[RECONNECT ERROR]', err?.message || err))
  }, delayMs)
}

async function createSocket() {
  if (!fs.existsSync(SESSION_DIR)) fs.mkdirSync(SESSION_DIR, { recursive: true })

  const { state, saveCreds } = await useMultiFileAuthState(SESSION_DIR)

  let version
  try {
    if (typeof fetchLatestWaWebVersion === 'function') {
      const latest = await fetchLatestWaWebVersion({})
      version = latest?.version
    }
  } catch {}

  const auth = {
    creds: state.creds,
    keys: typeof makeCacheableSignalKeyStore === 'function'
      ? makeCacheableSignalKeyStore(state.keys, logger)
      : state.keys
  }

  sock = makeWASocket({
    auth,
    ...(version ? { version } : {}),
    logger,
    browser: Browsers.macOS('Chrome'),
    syncFullHistory: false,
    markOnlineOnConnect: false
  })

  const currentSock = sock
  let replacedLocal = false

  sock.ev.on('creds.update', saveCreds)

  sock.ev.on('connection.update', async update => {
    if (sock !== currentSock && update.connection === 'close') return

    const { connection, lastDisconnect } = update

    if (connection === 'open') {
      halted = false
      reconnectAttempts = 0
      replacedRetries = 0
      badSessionRetries = 0

      console.log('✅ Call bot connected using RAZA-MD session:', sock.user?.id || 'unknown')
      startSessionSync()

      try {
        voipClient = new VoipClient({ autoRejectIncoming: true })

        if (typeof voipClient.connectWithSocket === 'function') {
          await voipClient.connectWithSocket(sock)
        } else if (typeof voipClient.connect === 'function') {
          await voipClient.connect(sock)
        } else if (typeof voipClient.init === 'function') {
          await voipClient.init(sock)
        }
        console.log('🎧 VoIP engine ready')
      } catch (err) {
        console.error('VoIP init failed:', err?.message || err)
        voipClient = null
      }
    }

    if (connection === 'close') {
      disposeSocket()

      const statusCode = lastDisconnect?.error?.output?.statusCode
      console.error(`[WA] Connection closed: ${statusCode || 'unknown'}`)

      if (statusCode === DisconnectReason.loggedOut) {
        halted = true
        console.error('❌ Logged out. Session invalid.')
        return
      }

      if (statusCode === DisconnectReason.connectionReplaced) {
        replacedLocal = true
        replacedRetries++
        if (replacedRetries > 6) {
          halted = true
          console.error('❌ Too many 440s. Another instance is using this SESSION_ID.')
          return
        }
        const wait = Math.min(15_000 * replacedRetries, 60_000)
        scheduleReconnect(wait, `Connection replaced (${replacedRetries}/6).`)
        return
      }

      if (statusCode === DisconnectReason.badSession) {
        badSessionRetries++
        if (badSessionRetries > 2) {
          halted = true
          console.error('❌ Bad session persisted. Re-pair needed.')
          return
        }
        forceRestore = true
        scheduleReconnect(3000, 'Bad session.')
        return
      }

      if (statusCode === DisconnectReason.restartRequired) {
        scheduleReconnect(1000, 'Restart required.')
        return
      }

      if (!replacedLocal && !halted) {
        scheduleReconnect(nextRetryDelay(), 'Connection lost.')
      }
    }
  })

  sock.ev.on('messages.upsert', async ({ messages, type }) => {
    if (type !== 'notify' && type !== 'append') return

    for (const msg of messages) {
      if (!msg?.message) continue
      const chatJid = msg.key?.remoteJid
      if (!chatJid) continue

      // Skip old history messages when type === 'append'
      const ts = Number(msg.messageTimestamp || 0)
      if (ts && (Date.now() / 1000 - ts) > 120) continue

      const text = getText(msg)
      if (!text) continue

      console.log(
        `[MSG] type=${type} fromMe=${msg.key.fromMe} chat=${chatJid} text="${text}"`
      )

      if (!isOwnerMessage(msg)) {
        console.log('[MSG] ignored — not owner')
        continue
      }

      if (!text.startsWith(PREFIX)) continue

      const body = text.slice(PREFIX.length).trim()
      if (!body) continue

      const parts = body.split(/\s+/)
      const cmd = parts.shift().toLowerCase()
      const args = parts

      try {
        if (cmd === 'playcall' || cmd === 'call') await handlePlayCall(chatJid, args)
        else if (cmd === 'callgroup') await handleCallGroup(chatJid, args)
        else if (cmd === 'stopcall' || cmd === 'hangup') await handleStopCall(chatJid)
        else if (cmd === 'callhistory' || cmd === 'ch') await handleCallHistory(chatJid)
        else if (cmd === 'ping') await send(chatJid, '🏓 Pong! Call bot online.')
        else if (cmd === 'help' || cmd === 'menu') {
          await send(chatJid,
            `📞 *RAZA CALL BOT*\n\n` +
            `• ${PREFIX}playcall <number> [song/URL]\n` +
            `• ${PREFIX}callgroup <groupJid> [song/URL]\n` +
            `• ${PREFIX}stopcall\n` +
            `• ${PREFIX}callhistory\n` +
            `• ${PREFIX}ping\n\n` +
            `Runs on RAZA-MD session via MySQL.`
          )
        }
      } catch (err) {
        console.error('[CMD ERROR]', err?.message || err)
        send(chatJid, `❌ Error: ${err?.message || err}`)
      }
    }
  })
}

async function connect() {
  if (connecting || halted) return
  connecting = true
  try {
    disposeSocket()

    const restored = await restoreSession(forceRestore)
    forceRestore = false

    if (!restored) {
      halted = true
      console.error('[SESSION] No session available. Stopping bot.')
      return
    }

    await createSocket()
  } catch (err) {
    console.error('[CONNECT ERROR]', err?.message || err)
    scheduleReconnect(5000, 'Connection setup failed.')
  } finally {
    connecting = false
  }
}

async function shutdown(signal) {
  console.log(`[PROCESS] ${signal} received, syncing session...`)
  try { voipClient?.endCall?.() } catch {}
  try { await doSyncSession() } catch {}
  try { sock?.end?.(new Error('Process terminated')) } catch {}
  process.exit(0)
}

process.on('uncaughtException', err => console.error('[PROCESS] Uncaught:', err?.stack || err))
process.on('unhandledRejection', err => console.error('[PROCESS] Unhandled:', err?.stack || err))
process.on('SIGTERM', () => shutdown('SIGTERM'))
process.on('SIGINT', () => shutdown('SIGINT'))

async function start() {
  console.log('╭──────────────────────────────╮')
  console.log('│  ʀᴀᴢᴀ ᴄᴀʟʟ ᴍᴜsɪᴄ ʙᴏᴛ        │')
  console.log('│  ʀᴀᴢᴀ-ᴍᴅ sᴇssɪᴏɴ + ᴍʏsǫʟ    │')
  console.log('╰──────────────────────────────╯')

  try {
    await ensureDb()
    console.log('[DB] MySQL session storage ready.')
  } catch (err) {
    console.error('[DB]', err?.message || err)
  }

  await connect()
}

start().catch(err => {
  console.error('Fatal startup error:', err?.stack || err)
  process.exit(1)
})
