/**
 * muse-driver.mjs
 * ------------------------------------------------------------------
 * Browser driver for Meta Muse (https://muse.ai) — the "Hatch" agent VM.
 *
 * WHY THIS EXISTS
 *   Muse chat is NOT a REST/SSE API. It is an RPC gateway over an
 *   *encrypted* WebSocket ("noise" transport: X25519 + HKDF + AES-GCM),
 *   with Ed25519-signed auth_token/notary_token in the WS URL. See
 *   https://hatch.metaaivm.com/v1/noise and methods like chat.stream.
 *
 *   Rather than reimplementing the Noise handshake (phase 2), this driver
 *   drives the REAL client in a real Chrome so the app performs all crypto
 *   itself. It then reads the rendered assistant reply from the DOM.
 *
 * SELECTORS (harvested from the captured client JS / HAR)
 *   composer root : [data-hatch-composer-root]
 *   editor        : [data-lexical-editor="true"]   (Lexical contenteditable)
 *   send          : Enter key (analytics event "composer_enter_key")
 *   streaming     : [data-testid="hatch-composer-stop-button"]
 *   messages      : [data-message-item] (data-message-role = user|assistant)
 *   error         : [data-testid="assistant-response-error-notice"]
 *   auth check    : POST /api/auth/check  -> { ok, viewer_id, access_token }
 * ------------------------------------------------------------------
 */
import fs from 'node:fs'
import path from 'node:path'
import { spawn, execFileSync } from 'node:child_process'
import { AsyncLocalStorage } from 'node:async_hooks'
import { fileURLToPath } from 'node:url'
import { toPng, dimensions, compare, hashHex, hammingHex, resizeTo, DEFAULT_MAX_SIZE, CHANGED_THRESHOLD_PCT } from './muse-media.mjs'

const __dirname = path.dirname(fileURLToPath(import.meta.url))

export const SELECTORS = {
  composerRoot: '[data-hatch-composer-root]',
  editor: '[data-lexical-editor="true"], [data-hatch-composer-root] textarea, [data-hatch-composer-prehydration-input], [data-hatch-composer-root] [contenteditable="true"]',
  stopButton: '[data-testid="hatch-composer-stop-button"]',
  actionSlot: '[data-hatch-composer-action-slot]',
  fileInput: '[data-hatch-composer-root] input[type="file"]',
  attachButton: '[data-hatch-composer-root] button[aria-label="Attach file"]',
  // One per attached file: the "x" on the preview chip the app renders once it accepted the file.
  attachmentChip: '[data-hatch-composer-root] button[aria-label="Remove attachment"]',
  message: '[data-message-item]',
  threadRow: '[data-testid="hatch-thread-row"]',
  assistant: '[data-message-item][data-message-role="assistant"]',
  user: '[data-message-item][data-message-role="user"]',
  errorNotice: '[data-testid="assistant-response-error-notice"]',
  approvalStack: '[data-hatch-composer-approval-stack]',
}

// Muse labels its media tiles in the ACCOUNT's language (tk3 is Vietnamese, 2026-12-13: the driver matched only the
// English label, counted 0 videos on a thread that had 2, and run.py waited 30 min then died). Match every known one.
const VIDEO_TILE_PREFIXES = ['Open animated video', 'Mở video có hoạt ảnh']
const IMAGE_TILE_PREFIXES = ['Open generated image', 'Mở hình ảnh đã tạo', 'Mở ảnh đã tạo']
const tileSel = (prefixes, scope = '') => prefixes.map((x) => `${scope}[aria-label^="${x}"]`).join(', ')
const VIDEO_TILE_RE = new RegExp('^(' + VIDEO_TILE_PREFIXES.join('|') + ')\\s*')

const APP_URL = process.env.MUSE_URL || 'https://muse.ai/'
const PROFILE_DIR =
  process.env.MUSE_PROFILE_DIR || path.join(__dirname, '.muse-profile')
// Headless by default: with no window, Chrome has nothing to activate, so a call can never pull the
// user's keystrokes into Muse. MUSE_HEADLESS=0 shows the window; muse_login shows it when sign-in is needed.
const HEADLESS = process.env.MUSE_HEADLESS !== '0'
const PROXY = process.env.MUSE_PROXY || ''
const BLOCKED_COUNTRIES = (process.env.MUSE_BLOCKED_COUNTRIES || 'VN').split(',').map((x) => x.trim().toUpperCase()).filter(Boolean)
const VIDEO_RE = /\b(video|animate|animation|image-to-video|i2v|clip)\b/i
const CHANNEL = process.env.MUSE_CHANNEL || 'chrome'
const LAUNCH_TIMEOUT = Number(process.env.MUSE_LAUNCH_TIMEOUT_MS || 60000)
// Streaming: only surface text that has been stable this long, so we never emit
// a mid-generation "skeleton" that Muse later rewrites (which would duplicate in
// an append-only SSE stream).
const STREAM_QUIET_MS = Number(process.env.MUSE_STREAM_QUIET_MS || 600)

// Multi-agent: every MCP client (each Claude session, each Orca tab) spawns its own muse-server, and a
// Chrome profile can only be opened by one browser. So nobody owns the browser: the first server starts
// Chrome DETACHED on the profile with a debugging port, and every server (that one included) attaches to
// it over CDP. A server exiting no longer closes the window under the others.
// The port belongs to the PROFILE: a second profile (e.g. .muse-profile-batch for the bulk shim) on the
// default port used to start a Chrome that could not bind it, stayed alive headless with no window and no
// port, and nobody could ever reach or close it - one orphan Chrome per launch race, until the Mac froze.
const DEFAULT_PROFILE_DIR = path.join(__dirname, '.muse-profile')
const portForProfile = (dir) => {
  if (path.resolve(dir) === DEFAULT_PROFILE_DIR) return 9333
  let h = 0
  for (const c of path.resolve(dir)) h = (h * 31 + c.charCodeAt(0)) >>> 0
  return 9334 + (h % 600)
}
const CDP_PORT = Number(process.env.MUSE_CDP_PORT || portForProfile(PROFILE_DIR))
// All muse-servers share one Chrome, so cap the tabs in that browser (each Muse tab is a ~350 MB renderer),
// not only the tabs of one process.
const MAX_TABS_TOTAL = Number(process.env.MUSE_MAX_TABS_TOTAL || 6)
const LEAN = process.env.MUSE_LEAN !== '0'
const RENDERER_LIMIT = Number(process.env.MUSE_RENDERER_LIMIT || 3)
const LAUNCH_LOCK = `${path.resolve(PROFILE_DIR)}.launch.lock`
const CHROME_START_TIMEOUT_MS = Number(process.env.MUSE_CHROME_START_TIMEOUT_MS || 45000)

/** PIDs of the main Chrome process(es) running on PROFILE_DIR (helpers excluded). */
function chromePidsOnProfile() {
  let out = ''
  try { out = execFileSync('ps', ['-axo', 'pid=,command='], { encoding: 'utf8', maxBuffer: 16 << 20 }) } catch { return [] }
  const flag = `--user-data-dir=${path.resolve(PROFILE_DIR)}`
  return out.split('\n').flatMap((line) => {
    const m = line.match(/^\s*(\d+)\s+(.*)$/)
    if (!m) return []
    const cmd = m[2]
    if (!(cmd.includes(`${flag} `) || cmd.endsWith(flag))) return []
    if (/Helper|crashpad/i.test(cmd)) return []
    return [Number(m[1])]
  })
}

/** Cross-process mutex: only one muse-server may start Chrome for a profile at a time. */
async function withLaunchLock(fn) {
  const deadline = Date.now() + CHROME_START_TIMEOUT_MS + 15000
  for (;;) {
    try { fs.mkdirSync(LAUNCH_LOCK); break } catch (e) {
      if (e.code !== 'EEXIST') throw e
      let age = 0
      try { age = Date.now() - fs.statSync(LAUNCH_LOCK).mtimeMs } catch { continue }
      if (age > CHROME_START_TIMEOUT_MS + 15000) { try { fs.rmdirSync(LAUNCH_LOCK) } catch {} continue } // holder died
      if (Date.now() > deadline) throw new Error(`another muse-server is still starting Chrome (${LAUNCH_LOCK})`)
      await sleep(300)
    }
  }
  try { return await fn() } finally { try { fs.rmdirSync(LAUNCH_LOCK) } catch {} }
}
// macOS: a headless Chrome started from /Applications/Google Chrome.app registers with LaunchServices as
// "Google Chrome" (com.google.Chrome). Clicking the user's Chrome icon then just activates that windowless
// Muse instance and the user's own Chrome never opens. So Muse runs a clone of the same app (same version:
// an older Chrome for Testing cannot read the newer profile and comes up logged out) under its own bundle
// id, marked background-only. APFS clone (cp -c) costs no disk; rebuilt when the user's Chrome updates.
// A background-only app never shows a window, so a headful run (MUSE_HEADLESS=0, muse_login) uses a second
// clone without that flag: same Chrome version and profile, so the login it stores is the one headless reads.
const SYSTEM_CHROME_APP = '/Applications/Google Chrome.app'
const MUSE_APPS = {
  background: { app: path.join(__dirname, '.muse-chrome', 'Muse Chrome.app'), id: 'ai.muse.chrome', name: 'Muse Chrome' },
  window: { app: path.join(__dirname, '.muse-chrome', 'Muse Chrome Login.app'), id: 'ai.muse.chrome.login', name: 'Muse Chrome Login' },
}
const plistGet = (app, key) => {
  try { return execFileSync('/usr/libexec/PlistBuddy', ['-c', `Print ${key}`, path.join(app, 'Contents/Info.plist')], { encoding: 'utf8' }).trim() } catch { return null }
}
/** Returns the binary of the clone for this mode, building it first if missing or stale. */
function ensureMuseChromeApp(headless) {
  const { app, id, name } = headless ? MUSE_APPS.background : MUSE_APPS.window
  const bin = path.join(app, 'Contents/MacOS/Google Chrome')
  const want = plistGet(SYSTEM_CHROME_APP, 'CFBundleShortVersionString')
  if (!want) throw new Error(`Google Chrome not found at ${SYSTEM_CHROME_APP}`)
  if (plistGet(app, 'CFBundleShortVersionString') === want && plistGet(app, 'CFBundleIdentifier') === id) return bin
  const tmp = `${app}.building-${process.pid}`
  fs.rmSync(tmp, { recursive: true, force: true })
  fs.mkdirSync(path.dirname(app), { recursive: true })
  execFileSync('cp', ['-cR', SYSTEM_CHROME_APP, tmp])
  const plist = path.join(tmp, 'Contents/Info.plist')
  execFileSync('/usr/libexec/PlistBuddy', ['-c', `Set CFBundleIdentifier ${id}`, '-c', `Set CFBundleName ${name}`, plist])
  if (headless) {
    try { execFileSync('/usr/libexec/PlistBuddy', ['-c', 'Add LSBackgroundOnly bool true', plist]) } catch {
      execFileSync('/usr/libexec/PlistBuddy', ['-c', 'Set LSBackgroundOnly true', plist])
    }
  }
  execFileSync('xattr', ['-cr', tmp])
  execFileSync('codesign', ['--force', '--deep', '--sign', '-', tmp], { stdio: 'ignore' })
  fs.rmSync(app, { recursive: true, force: true })
  fs.renameSync(tmp, app)
  return bin
}
const USE_MUSE_CHROME_APP = process.platform === 'darwin' && !process.env.MUSE_CHROME_PATH
const CHROME_PATH = process.env.MUSE_CHROME_PATH ||
  (process.platform === 'win32' ? 'C:\\Program Files\\Google\\Chrome\\Application\\chrome.exe' : 'google-chrome')
// Each call runs in its own tab, so parallel agents never type into or navigate each other's thread.
const MAX_TABS = Number(process.env.MUSE_MAX_TABS || 4)

// Tab hygiene (2026-12-02: 16 leftover thread tabs ≈ 6 GB in the shared Chrome froze a 16 GB Mac whose swap was full).
// - An idle tab closes after IDLE_TAB_MS (was: each process kept one idle tab forever).
// - Every process records the CDP target ids of the tabs it opened in TAB_DIR/<pid>.json; a page no live process
//   owns (its process exited — batch scripts end with process.exit and never close their tabs) is closed on the
//   next acquire. Pages are listed over the DevTools HTTP endpoint, so reaping needs no Playwright session.
// - When the machine is under critical memory pressure (kernel level 4, or swap ≥ 95 % full at level ≥ 2) the whole
//   browser gets one tab at a time.
const IDLE_TAB_MS = Number(process.env.MUSE_IDLE_TAB_MS || 180000)
const TAB_DIR = `${path.resolve(PROFILE_DIR)}.tabs`
const pidAlive = (pid) => { try { process.kill(pid, 0); return true } catch (e) { return e.code === 'EPERM' } }
let swapCache = { t: 0, tight: false }
function swapCritical() {
  if (process.platform !== 'darwin' || process.env.MUSE_IGNORE_SWAP === '1') return false
  if (Date.now() - swapCache.t < 30000) return swapCache.tight
  let tight = false
  try { // kernel pressure 4 = critical; or swap ≥ 95 % full while pressure ≥ 2 (used swap alone drains slowly)
    const lvl = Number(execFileSync('sysctl', ['-n', 'kern.memorystatus_vm_pressure_level'], { encoding: 'utf8' }).trim())
    const m = execFileSync('sysctl', ['-n', 'vm.swapusage'], { encoding: 'utf8' }).match(/total = ([\d.]+)M\s+used = ([\d.]+)M/)
    tight = lvl >= 4 || (lvl >= 2 && !!m && Number(m[2]) >= 0.95 * Number(m[1]))
  } catch {}
  swapCache = { t: Date.now(), tight }
  return tight
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms))

// Attachments: a remote fetch with no deadline used to hang muse_chat until its own 600s timeout with no
// error. Every step now has a deadline and a specific error.
const ATTACH_FETCH_TIMEOUT_MS = Number(process.env.MUSE_ATTACH_FETCH_TIMEOUT_MS || 30000)
const ATTACH_FETCH_RETRIES = 2
const ATTACH_TIMEOUT_MS = Number(process.env.MUSE_ATTACH_TIMEOUT_MS || 30000)
// muse_media fetches at most this many of a thread's newest media, so a long thread stays bounded.
const MAX_MEDIA_FETCH = 12
// Images whose sides are both under this are UI icons (Gmail/Calendar share badges, s200x200), not output.
const MIN_MEDIA_SIDE = 256
/** Muse's in-thread preview is 498x885; anything whose long side is under this is not the original. */
const PREVIEW_MAX_SIDE = 1000

/** fetch with a timeout per attempt; retries network errors/timeouts/5xx, fails fast on 4xx. */
async function fetchWithTimeout(url, { timeoutMs = ATTACH_FETCH_TIMEOUT_MS, retries = ATTACH_FETCH_RETRIES } = {}) {
  let lastErr
  for (let attempt = 0; attempt <= retries; attempt++) {
    try {
      const res = await fetch(url, { signal: AbortSignal.timeout(timeoutMs) })
      if (res.ok) return res
      if (res.status < 500) throw Object.assign(new Error(`attachment fetch failed: ${url} -> HTTP ${res.status}`), { fatal: true })
      lastErr = new Error(`HTTP ${res.status}`)
    } catch (err) {
      if (err.fatal) throw err
      lastErr = err && err.name === 'TimeoutError' ? new Error(`timed out after ${timeoutMs}ms`) : err
    }
    if (attempt < retries) await sleep(300 * (attempt + 1)) // short backoff: a flaky CDN, not a rate limit
  }
  throw new Error(`attachment fetch gave up after ${retries + 1} attempt(s): ${url} -> ${(lastErr && lastErr.message) || lastErr}`)
}

const localFile = (p) => {
  if (!fs.existsSync(p)) throw new Error(`attachment file not found: ${p}`)
  return p
}


// ---- Machine-wide caps (2026-12-13, user: "fix giới hạn số muse server", "nổ máy vì cắn ram") -------------------
// Every Claude session spawns its own muse-server, and the bulk shims add more (7 at once measured that day). An
// idle server costs ~1 MB, but one ATTACHED to Chrome keeps Playwright + a CDP session alive, and every Chrome
// profile left running costs 0.7–1.2 GB. So:
//  - attaching needs a slot: at most MAX_SERVERS servers attached at once, the rest wait;
//  - a server with no call for IDLE_DETACH_MS detaches and frees its slot; if then nobody holds a slot on that
//    Chrome and it is headless, the Chrome is closed (the next call starts it again in a few seconds);
//  - at most MAX_BROWSERS Muse Chrome profiles run at once: starting another first closes an idle headless one.
const RUN_DIR = path.join(process.env.HOME || __dirname, '.muse-run')
const SLOT_DIR = path.join(RUN_DIR, 'slots')
const MAX_SERVERS = Number(process.env.MUSE_MAX_SERVERS || 3)
const MAX_BROWSERS = Number(process.env.MUSE_MAX_BROWSERS || 2)
const IDLE_DETACH_MS = Number(process.env.MUSE_IDLE_DETACH_MS || 240000)
const SLOT_WAIT_MS = Number(process.env.MUSE_SLOT_WAIT_MS || 900000)

/** Live slot holders: [{slot, pid, port}] (stale ones removed). */
function slotHolders() {
  let names = []
  try { names = fs.readdirSync(SLOT_DIR) } catch {}
  const out = []
  for (const n of names) {
    const f = path.join(SLOT_DIR, n)
    let j = null
    try { j = JSON.parse(fs.readFileSync(f, 'utf8')) } catch {}
    if (!j || !pidAlive(j.pid)) { fs.rmSync(f, { force: true }); continue }
    out.push({ slot: n, ...j })
  }
  return out
}

/** Take a slot (wait while all MAX_SERVERS are held). Returns the slot file. */
async function acquireSlot(port) {
  fs.mkdirSync(SLOT_DIR, { recursive: true })
  const deadline = Date.now() + SLOT_WAIT_MS
  for (;;) {
    const mine = slotHolders().find((h) => h.pid === process.pid)
    if (mine) return path.join(SLOT_DIR, mine.slot)
    for (let i = 0; i < MAX_SERVERS; i++) {
      const f = path.join(SLOT_DIR, `slot-${i}.json`)
      try {
        fs.writeFileSync(f, JSON.stringify({ pid: process.pid, port, at: Date.now() }), { flag: 'wx' }) // atomic: fails if taken
        return f
      } catch (e) { if (e.code !== 'EEXIST') throw e }
    }
    if (Date.now() > deadline) {
      throw new Error(`muse: ${MAX_SERVERS} muse-server(s) already use Chrome (MUSE_MAX_SERVERS); waited ${Math.round(SLOT_WAIT_MS / 60000)} min. ` +
        `Holders: ${slotHolders().map((h) => h.pid).join(', ')}`)
    }
    await sleep(2000)
    slotHolders() // drops slots of dead processes
  }
}

/** Main processes of every Muse Chrome on this machine: [{pid, port, headless, profile}]. */
function museChromes() {
  let out = ''
  try { out = execFileSync('ps', ['-axo', 'pid=,command='], { encoding: 'utf8', maxBuffer: 16 << 20 }) } catch { return [] }
  const root = `--user-data-dir=${path.join(__dirname, '.muse-profile')}`
  return out.split('\n').flatMap((line) => {
    const m = line.match(/^\s*(\d+)\s+(.*)$/)
    if (!m || !m[2].includes(root) || /Helper|crashpad/i.test(m[2])) return []
    const port = (m[2].match(/--remote-debugging-port=(\d+)/) || [])[1]
    if (!port) return []
    return [{ pid: Number(m[1]), port: Number(port), headless: /--headless/.test(m[2]), profile: (m[2].match(/--user-data-dir=(\S+)/) || [])[1] }]
  })
}

/** Close a Muse Chrome nobody is attached to (headless only: a headed one is the user's VPN window). */
async function closeIdleChrome(c) {
  if (!c.headless || slotHolders().some((h) => h.port === c.port && h.pid !== process.pid)) return false
  try {
    const { chromium } = await import('playwright-core')
    const b = await chromium.connectOverCDP(`http://127.0.0.1:${c.port}`, { timeout: 5000 })
    const s = await b.newBrowserCDPSession()
    await s.send('Browser.close').catch(() => {})
  } catch { try { process.kill(c.pid, 'SIGTERM') } catch {} }
  return true
}

/** Before starting a Chrome for a new profile: keep at most MAX_BROWSERS running. */
async function makeRoomForBrowser(port) {
  const deadline = Date.now() + SLOT_WAIT_MS
  for (;;) {
    const others = museChromes().filter((c) => c.port !== port)
    if (others.length < MAX_BROWSERS) return
    for (const c of others) if (await closeIdleChrome(c)) { await sleep(1500); break }
    if (museChromes().filter((c) => c.port !== port).length < MAX_BROWSERS) return
    if (Date.now() > deadline) throw new Error(`muse: ${MAX_BROWSERS} Muse Chrome profiles already busy (MUSE_MAX_BROWSERS)`)
    await sleep(5000)
  }
}

class MuseDriver {
  constructor() {
    /** preview blob URL -> {buf, mime} of the original fetched from the image viewer (capped, oldest dropped). */
    this._originals = new Map()
    this.ctx = null
    this.browser = null
    this.lastError = null
    this._tab = new AsyncLocalStorage() // the tab of the call in flight
    this._lastPage = null               // tab of the latest call: target of follow-ups with no chat given
    this._tabs = new Set()              // tabs this process opened
    this._idle = []
    this._targetOf = new Map()          // page -> CDP targetId (for the cross-process tab registry)
    this._waiters = []
    this._launching = null
    this.headless = HEADLESS
    this._busy = 0
    this._slot = null
    this._detachTimer = null
  }

  /** The tab of the current call (inside _serial), else the one the latest call used. */
  get page() {
    const t = this._tab.getStore()
    return t || this._lastPage
  }

  /**
   * Run fn in a tab of its own (was: one shared tab, one call at a time). `prefer` (a thread URL or id)
   * picks the idle tab already showing that thread, then the latest call's tab, then any idle one; with
   * none idle a new tab opens, up to MAX_TABS per process, after which calls wait their turn.
   */
  async _serial(fn, prefer) {
    this._busy++
    clearTimeout(this._detachTimer)
    try {
      await this.launch()
      const page = await this._acquire(prefer)
      try {
        return await this._tab.run(page, fn)
      } finally {
        this._lastPage = page
        this._release(page)
      }
    } finally {
      this._busy--
      this._scheduleDetach()
    }
  }

  _scheduleDetach() {
    clearTimeout(this._detachTimer)
    if (this._busy) return
    this._detachTimer = setTimeout(() => { if (!this._busy) this._detach().catch(() => {}) }, IDLE_DETACH_MS)
    this._detachTimer.unref?.()
  }

  /** Idle: close our tabs, disconnect, free the slot; close the Chrome too when nobody else uses it. */
  async _detach() {
    await this.close()
    this._releaseSlot()
    const c = museChromes().find((x) => x.port === CDP_PORT)
    if (c && !process.env.MUSE_CDP) await closeIdleChrome(c)
  }

  _releaseSlot() {
    if (this._slot) { try { fs.rmSync(this._slot, { force: true }) } catch {} }
    this._slot = null
  }

  async _acquire(prefer) {
    for (;;) {
      this._idle = this._idle.filter((p) => !p.isClosed())
      for (const p of [...this._tabs]) if (p.isClosed()) this._tabs.delete(p)
      if (this._idle.length) {
        const want = prefer ? String(prefer) : null
        let i = want ? this._idle.findIndex((p) => p.url().includes(want)) : -1
        if (i < 0) i = this._idle.indexOf(this._lastPage)
        if (i < 0) i = 0
        const p = this._idle.splice(i, 1)[0]
        clearTimeout(p._museIdleTimer)
        return p
      }
      await this._reapOrphanTabs()
      const openInBrowser = this.ctx ? this.ctx.pages().filter((p) => !p.isClosed()).length : 0
      const total = swapCritical() ? 1 : MAX_TABS_TOTAL
      if (this._tabs.size < MAX_TABS && (openInBrowser < total || this._tabs.size === 0)) {
        const p = await this._newBackgroundPage()
        p.setDefaultTimeout(LAUNCH_TIMEOUT)
        this._tabs.add(p)
        return p
      }
      // tabs freed by ANOTHER muse-server never call our waiters: re-check every 2 s too
      await new Promise((r) => { this._waiters.push(r); setTimeout(r, 2000) })
    }
  }

  /**
   * ctx.newPage() opens a FOREGROUND tab, and Chrome then activates its window: whatever the user was
   * typing in (another app) lands in Muse's address bar. A background tab never takes focus; Playwright
   * drives it over CDP all the same.
   */
  async _newBackgroundPage() {
    const cdp = await this.browser.newBrowserCDPSession()
    try {
      const { targetId } = await cdp.send('Target.createTarget', { url: 'about:blank', background: true })
      this._registerTab(targetId) // before anything else: another process's reaper must see it as owned
      const deadline = Date.now() + 10000
      while (Date.now() < deadline) {
        for (const p of this.ctx.pages()) {
          if (this._tabs.has(p) || p.isClosed()) continue
          // a page can close between pages() and here (headful Chrome opening its first window): skip it
          const s = await this.ctx.newCDPSession(p).catch(() => null)
          if (!s) continue
          const info = await s.send('Target.getTargetInfo').catch(() => null).finally(() => s.detach().catch(() => {}))
          if (info && info.targetInfo.targetId === targetId) { this._targetOf.set(p, targetId); return p }
        }
        await sleep(100)
      }
      throw new Error(`background tab ${targetId} never showed up in Playwright`)
    } finally {
      cdp.detach().catch(() => {})
    }
  }

  _registerTab(targetId, drop = false) {
    try {
      fs.mkdirSync(TAB_DIR, { recursive: true })
      const f = path.join(TAB_DIR, `${process.pid}.json`)
      let ids = []
      try { ids = JSON.parse(fs.readFileSync(f, 'utf8')) } catch {}
      if (targetId) ids = drop ? ids.filter((x) => x !== targetId) : [...new Set([...ids, targetId])]
      fs.writeFileSync(f, JSON.stringify(ids)) // kept even when empty: "this process speaks the registry"
    } catch {}
  }

  _closeTab(page) {
    clearTimeout(page._museIdleTimer)
    this._tabs.delete(page)
    this._idle = this._idle.filter((p) => p !== page)
    if (this._lastPage === page) this._lastPage = this._idle[this._idle.length - 1] || null
    const id = this._targetOf.get(page)
    this._targetOf.delete(page)
    page.close().catch(() => {})
    if (id) this._registerTab(id, true)
  }

  /** Close Muse pages that no live process owns (their process exited without closing them). */
  async _reapOrphanTabs() {
    if (process.env.MUSE_CDP) return
    let pages
    try {
      const r = await fetch(`http://127.0.0.1:${CDP_PORT}/json/list`, { signal: AbortSignal.timeout(3000) })
      pages = (await r.json()).filter((t) => t.type === 'page')
    } catch { return }
    const owned = new Set()
    let files = []
    try { files = fs.readdirSync(TAB_DIR) } catch {}
    // A live Muse process without a registry file runs an older driver and never records its tabs: its pages would
    // look orphaned. Reap nothing until every live Muse process speaks the registry.
    let ps = ''
    try { ps = execFileSync('ps', ['-axo', 'pid=,command='], { encoding: 'utf8', maxBuffer: 16 << 20 }) } catch { return }
    const have = new Set(files.map((f) => Number(f.replace(/\.json$/, ''))))
    for (const line of ps.split('\n')) {
      const m = line.match(/^\s*(\d+)\s+(\S*node\S*)\s+(.*)$/)
      if (m && /muse/i.test(m[3]) && Number(m[1]) !== process.pid && !have.has(Number(m[1]))) return
    }
    for (const f of files) {
      const pid = Number(f.replace(/\.json$/, ''))
      const fp = path.join(TAB_DIR, f)
      if (!pid || !pidAlive(pid)) { fs.rmSync(fp, { force: true }); continue }
      try { for (const id of JSON.parse(fs.readFileSync(fp, 'utf8'))) owned.add(id) } catch {}
    }
    for (const t of pages) {
      if (owned.has(t.id)) continue
      await fetch(`http://127.0.0.1:${CDP_PORT}/json/close/${t.id}`, { signal: AbortSignal.timeout(3000) }).catch(() => {})
    }
  }

  _release(page) {
    if (!page.isClosed()) {
      if (this._idle.length >= 1) this._closeTab(page)
      else {
        this._idle.push(page)
        clearTimeout(page._museIdleTimer)
        page._museIdleTimer = setTimeout(() => { if (this._idle.includes(page)) this._closeTab(page) }, IDLE_TAB_MS)
        page._museIdleTimer.unref?.()
      }
    }
    const w = this._waiters.shift()
    if (w) w()
  }

  isRunning() {
    return !!(this.ctx && this.browser && this.browser.isConnected())
  }

  async launch() {
    this._registerTab(null) // announce: this process records its tabs (see _reapOrphanTabs)
    if (this.isRunning()) return
    if (!this._slot) this._slot = await acquireSlot(CDP_PORT)
    if (!this._launching) this._launching = this._launch().finally(() => { this._launching = null })
    return this._launching
  }

  async _launch() {
    const { chromium } = await import('playwright-core')
    const attach = async (url) => {
      const b = await chromium.connectOverCDP(url, { timeout: 5000 })
      this.browser = b
      this.ctx = b.contexts()[0] || (await b.newContext())
      b.on('disconnected', () => {
        this.browser = null
        this.ctx = null
        this._lastPage = null
        this._tabs.clear()
        this._idle = []
      })
    }

    if (process.env.MUSE_CDP) {
      // Escape hatch: attach to a Chrome you started yourself with --remote-debugging-port.
      await attach(process.env.MUSE_CDP)
      return
    }
    const url = `http://127.0.0.1:${CDP_PORT}`
    try {
      await attach(url) // another muse-server already started it
      return
    } catch { /* nobody has: start it */ }

    await makeRoomForBrowser(CDP_PORT) // outside the launch lock: this may wait minutes
    await withLaunchLock(async () => {
      try { await attach(url); return } catch { /* another server may have started it while we waited for the lock */ }
      await this._startChrome(attach, url)
    })
  }

  /** Start ONE Chrome on PROFILE_DIR (caller holds the launch lock) and attach to it. */
  async _startChrome(attach, url) {
    // A Chrome already on this profile but not answering on our port can never be reached (old muse-server
    // without the port flag, or a start that lost the port race): it only eats RAM. The profile is Muse's
    // own, so closing it is safe - and a new start on the same profile would just hand off to it.
    const stale = chromePidsOnProfile()
    if (stale.length) {
      // a busy Mac can miss attach's 5 s: give a live Chrome a long, cheap probe before calling it stale
      const alive = await fetch(`${url}/json/version`, { signal: AbortSignal.timeout(15000) }).then((r) => r.ok, () => false)
      if (alive) {
        const { chromium } = await import('playwright-core')
        const b = await chromium.connectOverCDP(url, { timeout: 30000 }).catch(() => null)
        if (b) { await b.close().catch(() => {}); return attach(url) }
      }
      for (const pid of stale) { try { process.kill(pid, 'SIGTERM') } catch {} }
      const until = Date.now() + 8000
      while (chromePidsOnProfile().length && Date.now() < until) await sleep(250)
      for (const pid of chromePidsOnProfile()) { try { process.kill(pid, 'SIGKILL') } catch {} }
      await sleep(500)
    }

    // under the launch lock: one server builds the clone
    const chromePath = USE_MUSE_CHROME_APP ? ensureMuseChromeApp(this.headless) : CHROME_PATH

    const args = [
      `--user-data-dir=${path.resolve(PROFILE_DIR)}`,
      `--remote-debugging-port=${CDP_PORT}`,
      '--no-first-run',
      '--no-default-browser-check',
      // Same cookie encryption as the playwright-launched Chrome that did the Meta login (it always passes
      // these): without them Chrome uses the real macOS keychain, cannot decrypt the stored cookies, and
      // muse.ai comes up logged out.
      '--use-mock-keychain',
      '--password-store=basic',
      '--disable-blink-features=AutomationControlled',
      // LEAN (2026-12-13, measured on a copy of the batch profile, 3 muse.ai tabs headless: 1226 MB / 10 processes →
      // 771 MB / 7, login kept): one renderer per tab instead of per site, no GPU process, no background downloads.
      // chrome-headless-shell / Lightpanda / Firefox were ruled out: logged out (older build than the profile) or
      // no extensions (VPN) or cannot run Muse. MUSE_LEAN=0 restores the old flags.
      ...(LEAN ? [
        '--disable-features=Translate,OptimizationGuideModelDownloading,IsolateOrigins,site-per-process,MediaRouter,AutofillServerCommunication',
        '--disable-site-isolation-trials',
        `--renderer-process-limit=${RENDERER_LIMIT}`,
        '--disable-gpu', '--disable-software-rasterizer',
        '--disable-component-update', '--disable-background-networking', '--disable-sync', '--disable-default-apps',
        '--mute-audio', '--metrics-recording-only', '--js-flags=--max-old-space-size=768',
      ] : ['--disable-features=Translate,OptimizationGuideModelDownloading']),
      // calls run in background tabs: keep them at full speed
      '--disable-background-timer-throttling',
      '--disable-backgrounding-occluded-windows',
      '--disable-renderer-backgrounding',
      '--window-size=1366,900',
      ...(this.headless ? ['--headless=new'] : []),
      // VPN for headless runs: a VPN browser extension does not reconnect when headless Chrome starts (measured
      // 2026-12-03: Surfshark loaded, egress still the home ISP). Route Chrome through the VPN's proxy instead,
      // e.g. MUSE_PROXY=socks5://127.0.0.1:1080 or http://host:port. Chrome cannot send proxy credentials
      // from a flag: use a proxy without auth (a VPN desktop app's local proxy), or keep a headed window with the
      // VPN extension connected and let the driver attach to it (scripts/open-profile-window.sh).
      ...(PROXY ? [`--proxy-server=${PROXY}`, '--proxy-bypass-list=<-loopback>'] : []),
      // Chrome activates itself when it opens its first window, even under `open -g`. Start with none:
      // every call's tab is a background one (_newBackgroundPage) and goes to APP_URL itself.
      '--no-startup-window',
    ]
    // macOS: spawning the binary makes Chrome the active app; `open -g -n` starts a new instance without
    // bringing it to the front, so the user keeps typing where they were.
    // A headful run is for the user (sign-in), so it may come to the front.
    const appBundle = process.platform === 'darwin' && chromePath.match(/^(.*?\.app)\//)
    const child = appBundle
      ? spawn('open', [...(this.headless ? ['-g'] : []), '-n', '-a', appBundle[1], '--args', ...args], { detached: true, stdio: 'ignore' })
      : spawn(chromePath, args, { detached: true, stdio: 'ignore' })
    child.on('error', () => {})
    child.unref()
    const deadline = Date.now() + CHROME_START_TIMEOUT_MS
    let last = null
    while (Date.now() < deadline) {
      await sleep(500)
      try { await attach(url); return } catch (e) { last = e }
    }
    // Never leave the Chrome we just started running unreachable: the next call would start another one.
    for (const pid of chromePidsOnProfile()) { try { process.kill(pid, 'SIGKILL') } catch {} }
    throw new Error(
      `Started Chrome on ${PROFILE_DIR} but nothing answered on ${url}: ${last && last.message}. ` +
        `A Chrome opened on this profile WITHOUT --remote-debugging-port (an older muse-server) is probably ` +
        `holding it - quit that Muse window, then call again.`,
    )
  }

  async gotoApp() {
    const p = await this.requirePage()
    if (!p.url().startsWith('https://muse.ai')) {
      await p.goto(APP_URL, { waitUntil: 'domcontentloaded', timeout: LAUNCH_TIMEOUT })
    }
    return p
  }

  async requirePage() {
    if (!this.isRunning()) await this.launch()
    if (!this.page) throw new Error('no tab: call through _serial')
    return this.page
  }

  /** Cookie-based auth probe performed from inside the page origin. */
  async checkAuth() {
    const p = await this.requirePage()
    try {
      const r = await p.evaluate(async () => {
        try {
          const res = await fetch('/api/auth/check', {
            method: 'POST',
            headers: { 'content-type': 'application/json' },
            body: '{}',
            credentials: 'same-origin',
          })
          const j = await res.json().catch(() => null)
          return { status: res.status, ok: !!(j && j.ok), viewerId: (j && j.viewer_id) || null }
        } catch (e) {
          return { status: 0, ok: false, error: String(e) }
        }
      })
      return r
    } catch (e) {
      return { status: 0, ok: false, error: String(e) }
    }
  }

  async hasComposer() {
    const p = await this.requirePage()
    try {
      await p.locator(SELECTORS.editor).first().waitFor({ state: 'visible', timeout: 8000 })
      return true
    } catch {
      return false
    }
  }

  async status() {
    if (!this.isRunning()) {
      try { await this.launch() } catch (e) {
        return { browserRunning: false, url: null, loggedIn: false, composerReady: false, profileDir: PROFILE_DIR, headless: this.headless, error: e.message }
      }
    }
    return this._serial(async () => {
      await this.gotoApp()
      const auth = await this.checkAuth()
      const composerReady = await this.hasComposer()
      // Country Chrome actually exits from: video generation is region-locked, so this tells a 403 "not available in
      // your country/region" apart from a VPN that is installed but not connected (headless extension, 2026-12-03).
      const egress = await this.egressCountry()
      return {
        browserRunning: true,
        url: this.page.url(),
        loggedIn: auth.ok,
        viewerId: auth.viewerId || null,
        composerReady,
        profileDir: PROFILE_DIR,
        headless: this.headless,
        cdp: `127.0.0.1:${CDP_PORT}`,
        egressCountry: egress,
        proxy: PROXY || null,
        tabs: this._tabs.size,
      }
    })
  }

  /** Open the app and, if needed, wait for the user to complete Meta login. */
  async login(timeoutMs = 300000) {
    // Logged out, muse.ai redirects to the Meta sign-in and the status navigation aborts: that is "not logged in" too.
    const loggedIn = await this.status().then((st) => st.loggedIn, () => false)
    if (this.headless && !loggedIn) await this._relaunchWithWindow()
    return this._serial(() => this._login(timeoutMs))
  }

  /** Meta sign-in needs a window the user can type in: restart the shared Chrome headful. */
  async _relaunchWithWindow() {
    this.headless = false
    // the browser may already be gone (another muse-server restarting it): then there is nothing to close
    const cdp = this.browser && (await this.browser.newBrowserCDPSession().catch(() => null))
    if (cdp) await cdp.send('Browser.close').catch(() => {})
    const deadline = Date.now() + 10000
    while (this.isRunning() && Date.now() < deadline) await sleep(200)
    await sleep(1000) // let Chrome release the profile lock before the next launch takes it
  }

  async _login(timeoutMs) {
    await this.gotoApp().catch(() => {}) // a redirect to the sign-in page aborts this navigation; the window is open either way
    const deadline = Date.now() + timeoutMs
    while (Date.now() < deadline) {
      const auth = await this.checkAuth()
      if (auth.ok) return { loggedIn: true, viewerId: auth.viewerId || null }
      await sleep(2000)
    }
    return { loggedIn: false, hint: 'Complete the Meta sign-in in the opened Chrome window, then call muse_login again or muse_status.' }
  }

  async _newChat() {
    const p = await this.requirePage()
    await this.gotoApp()
    // "New side chat" now sits behind Chats (hatch-chat-switcher-trigger) -> Side chat options. The old
    // fallback - reload the home composer - silently dropped every "new thread" into the ONE main chat,
    // where parallel callers then read each other's replies. So no fallback: a new thread or an error.
    await p.keyboard.press('Escape').catch(() => {})
    const compose = p.locator('[data-testid="hatch-chat-compose"]').first()
    const menuItem = p.getByRole('menuitem', { name: /new side chat/i }).first()
    const emptyBtn = p.locator('[data-testid="hatch-side-chats-panel-content"]').getByRole('button', { name: /new side chat/i }).first()
    const visible = (l) => l.isVisible().catch(() => false)
    // Wide window: the sidebar's "+" by Side chats IS hatch-chat-compose. Narrow: it hides behind the
    // Chats switcher. Wait for whichever renders - checking once raced the app still hydrating.
    const trigger = p.locator('[data-testid="hatch-chat-switcher-trigger"]').first()
    await compose.or(trigger).first().waitFor({ state: 'visible', timeout: 30000 })
    if (!(await visible(compose))) {
      await trigger.click({ timeout: 5000 })
      await sleep(700)
    }
    if (await visible(compose)) {
      await compose.click({ timeout: 10000 })
    } else if (await visible(emptyBtn)) {
      // account with no side chat yet: the panel shows "Start a side chat" + a plain "New side chat" button
      await emptyBtn.click({ timeout: 10000 })
    } else {
      await p.locator('[data-testid="hatch-side-chats-options"]').first().click({ timeout: 10000 })
      await sleep(700)
      await menuItem.click({ timeout: 10000 })
    }
    await sleep(1200)
    await this.waitForComposer()
    return { ok: true, url: p.url() }
  }

  async newChat() {
    return this._serial(() => this._newChat())
  }

  /**
   * Normalize attachment entries into Playwright file payloads.
   * Accepts: "C:\\path\\img.png" | { path } | { url } (http/https/data:) |
   *          { name, mimeType, buffer } (Buffer or base64 string).
   */
  async _toFilePayloads(files) {
    const out = []
    for (const f of files || []) {
      if (!f) continue
      let e = f
      if (typeof e === 'string') e = /^(https?:|data:)/i.test(e) ? { url: e } : { path: e }

      if (e.buffer) {
        const buf = Buffer.isBuffer(e.buffer) ? e.buffer : Buffer.from(e.buffer, 'base64')
        out.push({ name: e.name || 'file', mimeType: e.mimeType || 'application/octet-stream', buffer: buf })
        continue
      }
      if (e.url && /^data:/i.test(e.url)) {
        const m = e.url.match(/^data:([^;,]*)(;base64)?,(.*)$/s)
        if (m) {
          const buf = Buffer.from(m[3], m[2] ? 'base64' : 'utf8')
          out.push({ name: e.name || `attachment`, mimeType: m[1] || e.mimeType || 'application/octet-stream', buffer: buf })
          continue
        }
      }
      if (e.url && /^file:\/\//i.test(e.url)) { out.push(localFile(fileURLToPath(e.url))); continue }
      if (e.url && /^https?:\/\//i.test(e.url)) {
        const res = await fetchWithTimeout(e.url)
        const buf = Buffer.from(await res.arrayBuffer())
        let name = e.name
        if (!name) { try { name = decodeURIComponent(new URL(e.url).pathname.split('/').pop()) || 'attachment' } catch { name = 'attachment' } }
        out.push({ name, mimeType: res.headers.get('content-type') || e.mimeType || 'application/octet-stream', buffer: buf })
        continue
      }
      if (e.url) { out.push(localFile(e.url)); continue } // bare local path passed via `url`
      if (e.path) out.push(localFile(e.path))
    }
    return out
  }

  /** Attach files/images/videos to the composer (no send). */
  async attachFiles(files) {
    return this._serial(() => this._attachFiles(files))
  }

  async _attachFiles(files) {
    const payloads = await this._toFilePayloads(files)
    if (!payloads.length) return { ok: true, count: 0 }
    await this.requirePage()
    await this.gotoApp()
    await this.waitForComposer()
    await this._setAttachments(payloads)
    return { ok: true, count: payloads.length }
  }

  /** Put payloads on the composer and wait until the app shows a chip for each, instead of a blind sleep. */
  async _setAttachments(payloads) {
    const p = await this.requirePage()
    const chips = p.locator(SELECTORS.attachmentChip)
    const before = await chips.count()
    await p.locator(SELECTORS.fileInput).first().setInputFiles(payloads, { timeout: ATTACH_TIMEOUT_MS })
    const deadline = Date.now() + ATTACH_TIMEOUT_MS
    while ((await chips.count()) < before + payloads.length) {
      if (Date.now() > deadline) {
        throw new Error(`attachment did not register within ${ATTACH_TIMEOUT_MS}ms: ${(await chips.count()) - before}/${payloads.length} file(s) shown in the composer. Check the file type, or muse_dump_dom if the chip markup changed.`)
      }
      await sleep(250)
    }
  }

  async waitForComposer(timeoutMs = 90000) {
    const p = await this.requirePage()
    await p.locator(SELECTORS.editor).first().waitFor({ state: 'visible', timeout: timeoutMs })
    // wait until not busy (aria-busy on composer root)
    const root = p.locator(SELECTORS.composerRoot).first()
    try {
      await root.waitFor({ state: 'visible', timeout: 10000 })
      const start = Date.now()
      while (Date.now() - start < 15000) {
        const busy = await root.getAttribute('aria-busy')
        if (busy !== 'true') break
        await sleep(250)
      }
    } catch {
      /* composer root optional */
    }
  }

  async composerText() {
    const p = await this.requirePage()
    try {
      const el = p.locator(SELECTORS.editor).first()
      const tag = await el.evaluate((e) => e.tagName)
      if (tag === 'TEXTAREA' || tag === 'INPUT') return await el.inputValue()
      return await el.innerText()
    } catch {
      return ''
    }
  }

  /**
   * Send a prompt and wait for the assistant reply to finish streaming.
   * @returns {Promise<{reply:string, messages:string[], threadUrl:string, elapsedMs:number, error?:string, timedOut?:boolean, needsApproval?:boolean}>}
   */
  async _run(prompt, { timeoutMs = 240000, newThread = false, onDelta, files, chat } = {}) {
    const hasFiles = Array.isArray(files) && files.length > 0
    if ((!prompt || !prompt.trim()) && !hasFiles) throw new Error('prompt is empty')
    const p = await this.requirePage()
    if (newThread) await this._newChat()
    else if (chat !== undefined && chat !== null && chat !== '') await this._openChat(chat)
    else await this.gotoApp()
    await this.waitForComposer()

    // Clear any transient error notice.
    this.lastError = null

    // Attach images/videos/files (if any) before typing the prompt.
    if (hasFiles) {
      const payloads = await this._toFilePayloads(files)
      if (payloads.length) await this._setAttachments(payloads)
    }

    const before = await p.locator(SELECTORS.assistant).count()

    // Focus + fill the composer. insertText is O(1) for big prompts;
    // fall back to per-key typing if the editor ignores it.
    const editor = p.locator(SELECTORS.editor).first()
    await editor.click()
    await p.keyboard.press('Control+A').catch(() => {})
    await p.keyboard.press('Delete').catch(() => {})
    try { if (prompt) await p.keyboard.insertText(prompt) } catch { /* fall back below */ }
    await sleep(120)
    if (prompt && !(await this.composerText()).trim()) {
      await p.keyboard.type(prompt, { delay: 1 })
    }
    await sleep(150)

    const t0 = Date.now()
    await p.keyboard.press('Enter')

    // Confirm the message actually left the composer; else click the send action.
    let sent = false
    for (let i = 0; i < 10; i++) {
      await sleep(300)
      const txt = (await this.composerText()).trim()
      const stop = await p.locator(SELECTORS.stopButton).count()
      if (txt.length === 0 || stop > 0) { sent = true; break }
    }
    if (!sent) {
      const slot = p.locator(`${SELECTORS.actionSlot} button`).last()
      if (await slot.count()) { await slot.click({ timeout: 5000 }).catch(() => {}) }
      await p.keyboard.press('Control+Enter').catch(() => {})
    }

    // Wait for the reply to complete.
    const deadline = t0 + timeoutMs
    let started = false
    let lastText = ''
    let committed = ''
    let stableSince = Date.now()
    let timedOut = false

    while (Date.now() < deadline) {
      const stop = await p.locator(SELECTORS.stopButton).count()
      if (stop > 0) started = true
      const n = await p.locator(SELECTORS.assistant).count()
      if (n > before) {
        const txt = await p.locator(SELECTORS.assistant).last().innerText().catch(() => '')
        if (txt !== lastText) {
          lastText = txt
          stableSince = Date.now()
        }
        const idle = Date.now() - stableSince
        // Commit only stable + monotonic growth (never a re-written draft).
        if (onDelta && txt && txt !== committed && txt.startsWith(committed) && idle >= STREAM_QUIET_MS) {
          committed = txt
          try { onDelta(committed) } catch { /* ignore */ }
        }
        if (stop === 0 && ((started && idle > 1200) || (!started && idle > 2500))) break
      }
      if (await p.locator(SELECTORS.errorNotice).count()) {
        this.lastError = await p.locator(SELECTORS.errorNotice).first().innerText().catch(() => 'assistant error')
      }
      await sleep(300)
    }
    if (Date.now() >= deadline) timedOut = true

    const items = await p.locator(SELECTORS.assistant).evaluateAll(
      (els, start) => els.slice(start).map((e) => (e.innerText || '').trim()).filter(Boolean),
      before,
    )
    const reply = (items.length ? items[items.length - 1] : lastText).trim()
    const needsApproval = (await p.locator(SELECTORS.approvalStack).count()) > 0

    // Flush any remainder that arrived after the last stable commit.
    if (onDelta && reply && reply !== committed && reply.startsWith(committed)) {
      try { onDelta(reply) } catch { /* ignore */ }
    }

    return {
      reply,
      messages: items,
      threadUrl: p.url(),
      elapsedMs: Date.now() - t0,
      ...(this.lastError ? { error: this.lastError } : {}),
      ...(timedOut ? { timedOut: true } : {}),
      ...(needsApproval ? { needsApproval: true } : {}),
    }
  }

  /** Send a prompt and wait for the full assistant reply. */
  /** Country Chrome exits from (null if unknown). */
  async egressCountry() {
    const p = await this.requirePage()
    // a fresh tab is about:blank, where the fetch fails -> "unknown" -> every video blocked; measure from the app page
    if (!/^https?:/.test(p.url())) await this.gotoApp().catch(() => {})
    return p.evaluate(() => fetch('https://ipinfo.io/json').then((r) => r.json()).then((j) => j.country || null), null).catch(() => null)
  }

  /**
   * Hard rule (owner, 2026-12-03): a video request is only sent when the VPN is on. One 403 "not available in your
   * country/region" makes Muse refuse that request for the whole ACCOUNT, even reworded or in a new chat — so a
   * request sent from a blocked country burns it. Blocked: MUSE_BLOCKED_COUNTRIES (default VN); unknown = blocked.
   */
  async _guardVideo(prompt) {
    if (!VIDEO_RE.test(prompt || '')) return
    const c = await this.egressCountry()
    if (!c || BLOCKED_COUNTRIES.includes(c)) {
      throw new Error(`VPN off: egress country ${c || 'unknown'} — video request NOT sent (one region 403 locks it for the account). Connect the VPN in the Muse window (scripts/open-profile-window.sh), check muse_status.egressCountry, then retry.`)
    }
  }

  async chat(prompt, opts = {}) {
    // the egress check needs a tab, and tabs only exist inside _serial
    return this._serial(async () => { await this._guardVideo(prompt); return this._run(prompt, opts) }, opts.chat)
  }

  /**
   * Same as chat(), but streams incremental text.
   * @param {(fullText:string)=>void} opts.onDelta called with the cumulative reply text
   */
  async chatStream(prompt, opts = {}) {
    // the egress check needs a tab, and tabs only exist inside _serial
    return this._serial(async () => { await this._guardVideo(prompt); return this._run(prompt, opts) }, opts.chat)
  }

  async readLast() {
    return this._serial(() => this._readLast())
  }

  async _readLast() {
    const p = await this.requirePage()
    await this.gotoApp()
    const n = await p.locator(SELECTORS.assistant).count()
    if (!n) return { reply: '', messages: [], threadUrl: p.url() }
    const reply = await p.locator(SELECTORS.assistant).last().innerText().catch(() => '')
    return { reply: reply.trim(), messages: [reply.trim()], threadUrl: p.url() }
  }

  /** List the chats shown in the Muse sidebar (Main chat, Channels, Side chats). */
  async listChats(query) {
    return this._serial(() => this._listChats(query))
  }

  async _listChats(query) {
    const p = await this.requirePage()
    await this.gotoApp()
    await sleep(400)
    let chats = await p.locator(SELECTORS.threadRow).evaluateAll((els) =>
      els.map((el) => ({
        title: (el.innerText || '').replace(/\s+/g, ' ').replace(/\s*More thread actions\s*$/i, '').trim(),
        active: el.getAttribute('aria-current') === 'page' || el.getAttribute('aria-selected') === 'true',
      })).filter((c) => c.title),
    )
    if (query) {
      const q = String(query).toLowerCase()
      chats = chats.filter((c) => c.title.toLowerCase().includes(q))
    }
    return { chats, threadUrl: p.url() }
  }

  /**
   * Open a chat. `target` can be:
   *   - a number         -> chat index from listChats()
   *   - a title/name     -> matched (substring, case-insensitive) against the sidebar
   *   - a thread URL or bare thread id (uuid) -> navigated to directly
   *   - null/undefined   -> the home / main chat
   */
  async openChat(target) {
    return this._serial(() => this._openChat(target), typeof target === 'string' ? target : undefined)
  }

  async _openChat(target) {
    const p = await this.requirePage()
    if (target === null || target === undefined || target === '') {
      await this.gotoApp()
    } else if (typeof target === 'number') {
      await this.gotoApp()
      const row = p.locator(SELECTORS.threadRow).nth(target)
      if (!(await row.count())) throw new Error(`chat index ${target} out of range`)
      await row.click()
    } else {
      const s = String(target).trim()
      if (/^https?:\/\//i.test(s)) {
        await p.goto(s, { waitUntil: 'domcontentloaded', timeout: LAUNCH_TIMEOUT })
      } else if (/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i.test(s)) {
        await p.goto(`https://muse.ai/thread/${s}`, { waitUntil: 'domcontentloaded', timeout: LAUNCH_TIMEOUT })
      } else {
        await this.gotoApp()
        const row = p.locator(SELECTORS.threadRow, { hasText: s }).first()
        if (!(await row.count())) throw new Error(`no chat matching "${s}"`)
        await row.click()
      }
    }
    await sleep(1200)
    await this.waitForComposer()
    return { ok: true, url: p.url() }
  }

  /** Read messages of the currently open chat. */
  async readChat(max = 100) {
    return this._serial(() => this._readChat(max))
  }

  async _readChat(max = 100) {
    const p = await this.requirePage()
    const all = await p.locator(SELECTORS.message).evaluateAll((els) =>
      els
        .map((el) => {
          const text = (el.innerText || '').replace(/^(You:|User message:|Assistant message:)\s*/i, '').trim()
          const media = [...new Set(
            [...el.querySelectorAll('a[href], img[src], video[src], source[src]')]
              .map((n) => n.href || n.currentSrc || n.src || (n.getAttribute && n.getAttribute('src')))
              .filter((u) => u && /^(https?:|blob:)/i.test(u)),
          )]
          return { role: el.getAttribute('data-message-role') || '', text, ...(media.length ? { media } : {}) }
        })
        .filter((m) => m.text || (m.media && m.media.length)),
    )
    return { messages: all.slice(-max), count: all.length, threadUrl: p.url() }
  }

  /** Extract media links (images/videos/attachments) from a chat's messages, optionally downloading. */
  async chatMedia(chat, opts = {}) {
    return this._serial(() => this._chatMedia(chat, opts), typeof chat === 'string' ? chat : undefined)
  }

  async _chatMedia(chat, { download = false, dir, images = false, maxSize = DEFAULT_MAX_SIZE, which = 'last', baseline, minWidth = PREVIEW_MAX_SIDE, resize } = {}) {
    const p = await this.requirePage()
    if (chat !== undefined && chat !== null && chat !== '') await this._openChat(chat)
    else await this.gotoApp()
    // A thread opened in a fresh tab (any tab, now that calls get their own) renders its messages and
    // images a few seconds after the composer: wait for an assistant image/link before scanning.
    const hasMedia = () => p.locator(`${SELECTORS.assistant} img[src], ${SELECTORS.assistant} video[src], ${SELECTORS.assistant} a[href]`).count()
    for (let t = 0; t < 40 && !(await hasMedia().catch(() => 0)); t++) await sleep(500)
    // A <video> gets its blob src seconds after its poster <img>: one scan sees only the poster and the video
    // is lost (muse-batch counted media, never saw count grow, reported "no video"). Rescan until stable.
    let items = [], key = '', calm = 0
    for (let t = 0; t < 30 && calm < 3; t++) {
      if (t) await sleep(500)
      items = await this._scanMedia(p)
      const k = items.map((m) => m.urls.join(' ')).join('|')
      // An empty list is not "stable": the blob <img> lands ~2 s after the thread paints, and 3 empty
      // scans (1.5 s) used to end the loop first (muse_media count: 0 on a thread that has the image).
      calm = k && k === key ? calm + 1 : 0
      key = k
    }
    // Muse paints a ~500 px webp preview first and swaps in the full-size PNG a few seconds later (new blob URL).
    // Wait (max ~15 s) until no assistant image is still a preview, then rescan, or downloads are thumbnails.
    const stillPreview = () => p.evaluate((min) =>
      [...document.querySelectorAll('[data-message-role="assistant"] img[src^="blob:"]')]
        .some((i) => i.complete && i.naturalWidth > 0 && Math.max(i.naturalWidth, i.naturalHeight) < min), minWidth).catch(() => false)
    if (items.length && (await stillPreview())) {
      for (let t = 0; t < 10 && (await stillPreview()); t++) await sleep(500)
      // Since 2026-12-10 the thread shows only a ~124 px tile backed by the 498x885 preview; the original is
      // fetched only when the image viewer opens ("Open generated image" button). Open each one, then rescan.
      if (await stillPreview()) await this._openOriginals(p, minWidth)
      items = await this._scanMedia(p)
    }
    const all = [...new Set(items.flatMap((m) => m.urls))]
    const videoCount = items.reduce((n, m) => n + m.videos, 0)
    const result = { items, urls: all, count: all.length, videoCount, threadUrl: p.url() }
    if (download && all.some((u) => u.startsWith('muse-video:') && !this._originals.has(u))) await this._openVideos(p)
    if (download && all.length) result.downloads = await this._downloadMedia(all, dir, { minWidth, resize })
    if (images) Object.assign(result, await this._mediaImages(all, { maxSize, which, baseline }))
    return result
  }

  /**
   * Open the viewer of every assistant image still smaller than [minWidth] so Muse swaps the original into the
   * message (new blob URL), then close it. Muse 2026-12-10: originals load only through the viewer.
   */
  async _openOriginals(p, minWidth) {
    const buttons = p.locator(tileSel(IMAGE_TILE_PREFIXES, `${SELECTORS.assistant} `))
    const n = await buttons.count().catch(() => 0)
    for (let k = 0; k < n; k++) {
      // The tile inside the button is the preview: its blob URL is the key the scan/download will ask for.
      const preview = await buttons.nth(k).evaluate((b, min) => {
        const img = b.querySelector('img[src^="blob:"]')
        return img && img.naturalWidth > 0 && Math.max(img.naturalWidth, img.naturalHeight) < min ? img.src : null
      }, minWidth).catch(() => null)
      if (!preview) continue
      const clicked = await buttons.nth(k).click({ timeout: 5000 }).then(() => true, (e) => { log('openOriginals click failed:', e && e.message && e.message.split('\n')[0]); return false })
      if (!clicked) continue
      // The viewer shows the original as its own <img> (outside the message); Muse does not always swap it into
      // the thread, and the blob may be revoked once the viewer closes: fetch it while open.
      let big = null
      for (let t = 0; t < 30 && !big; t++) {
        await sleep(500)
        big = await p.evaluate((min) => {
          const i = [...document.querySelectorAll('img[src^="blob:"]')]
            .filter((x) => !x.closest('[data-message-role]') && Math.max(x.naturalWidth, x.naturalHeight) >= min)
            .sort((a, b) => b.naturalWidth - a.naturalWidth)[0]
          return i ? i.src : null
        }, minWidth).catch(() => null)
      }
      if (big) {
        try {
          this._originals.set(preview, await this._fetchBytes(big))
          while (this._originals.size > 24) this._originals.delete(this._originals.keys().next().value)
        } catch (e) { log('openOriginals fetch failed:', e && e.message) }
      } else log('openOriginals: viewer showed no image >=', minWidth, 'px')
      await p.keyboard.press('Escape').catch(() => {})
      await sleep(400)
    }
  }

  /**
   * Open the viewer of every "Open animated video" tile in the assistant messages and keep the full mp4 bytes under
   * the tile key muse-video:<name> (see _scanMedia). The viewer's <video> is the largest one outside any message.
   */
  async _openVideos(p) {
    const tiles = p.locator(tileSel(VIDEO_TILE_PREFIXES, `${SELECTORS.assistant} `))
    const n = await tiles.count().catch(() => 0)
    for (let k = 0; k < n; k++) {
      const key = 'muse-video:' + ((await tiles.nth(k).getAttribute('aria-label').catch(() => '')) || '').replace(VIDEO_TILE_RE, '').trim()
      if (this._originals.has(key)) continue
      const before = await p.evaluate(() => [...document.querySelectorAll('video')].map((v) => v.currentSrc || v.src)).catch(() => [])
      const clicked = await tiles.nth(k).click({ timeout: 5000 }).then(() => true, (e) => { log('openVideos click failed:', e && e.message && e.message.split('\n')[0]); return false })
      if (!clicked) continue
      let src = null
      for (let t = 0; t < 40 && !src; t++) {
        await sleep(500)
        src = await p.evaluate((old) => {
          const v = [...document.querySelectorAll('video')]
            .filter((x) => !x.closest('[data-message-role]') && x.videoWidth > 0 && !old.includes(x.currentSrc || x.src))
            .sort((a, b) => b.videoWidth * b.videoHeight - a.videoWidth * a.videoHeight)[0]
          return v ? v.currentSrc || v.src : null
        }, before).catch(() => null)
      }
      if (src) {
        try {
          const got = await this._fetchBytesIn(p, src)
          this._originals.set(key, { buf: got.buf, mime: got.mime || 'video/mp4' })
          while (this._originals.size > 24) this._originals.delete(this._originals.keys().next().value)
        } catch (e) { log('openVideos fetch failed:', e && e.message) }
      } else log('openVideos: viewer showed no video for', key)
      await p.keyboard.press('Escape').catch(() => {})
      await sleep(400)
    }
  }

  /** Fetch a blob/http URL's bytes inside page p (blob URLs only resolve in the tab that created them). */
  async _fetchBytesIn(p, u) {
    const r = await p.evaluate(async (url) => {
      const res = await fetch(url)
      const bytes = new Uint8Array(await res.arrayBuffer())
      let s = ''
      for (let i = 0; i < bytes.length; i += 0x8000) s += String.fromCharCode.apply(null, bytes.subarray(i, i + 0x8000))
      return { mime: res.headers.get('content-type') || '', b64: btoa(s) }
    }, u)
    return { buf: Buffer.from(r.b64, 'base64'), mime: r.mime }
  }

  _scanMedia(p) {
    return p.locator(SELECTORS.message).evaluateAll((els, vpre) =>
      els
        .map((el, index) => {
          const role = el.getAttribute('data-message-role') || ''
          const urls = [...new Set(
            [...el.querySelectorAll('a[href], img[src], video[src], source[src]')]
              .map((n) => n.href || n.currentSrc || n.src || (n.getAttribute && n.getAttribute('src')))
              .filter((u) => u && /^(https?:|blob:)/i.test(u)),
          )]
          const text = (el.innerText || '').replace(/^(You:|User message:|Assistant message:)\s*/i, '').replace(/\s+/g, ' ').trim()
          // Since 2026-12-11 a generated video is only a tile button "Open animated video <name>.mp4" in the thread; the
          // <video> exists only inside the viewer (outside the message). Key each tile as muse-video:<name> so it is
          // counted and downloaded (_openVideos fetches the mp4 through the viewer). The animated "Muse avatar" is a
          // <video> too, but it is not inside a message.
          const tiles = [...el.querySelectorAll(vpre.map((x) => `[aria-label^="${x}"]`).join(', '))]
            .map((b) => { const l = b.getAttribute('aria-label') || ''; const x = vpre.find((y) => l.startsWith(y)) || ''; return 'muse-video:' + l.slice(x.length).trim() })
          urls.push(...tiles.filter((k) => !urls.includes(k)))
          const videos = el.querySelectorAll('video[src], video source[src]').length + tiles.length
          return { index, role, text: text.slice(0, 120), urls, videos }
        })
        .filter((m) => m.urls.length),
      VIDEO_TILE_PREFIXES,
    )
  }

  /**
   * Turn a thread's media URLs (DOM order, oldest first) into PNGs ready for MCP image blocks, and measure
   * how much the newest image differs from the one before it (or from `baseline`: a file path, or the
   * 16-hex `hash` an earlier call returned). Raw PNG bytes go in `imageBuffers`, which the MCP server
   * strips out of the JSON it returns.
   */
  async _mediaImages(urls, { maxSize, which, baseline }) {
    const found = []
    for (const u of urls.slice(-MAX_MEDIA_FETCH)) {
      if (/\.(mp4|webm|mov)(\?|$)/i.test(u)) continue
      const got = await this._fetchBytes(u).catch(() => null)
      if (!got || !/^image\//i.test(got.mime || 'image/')) continue
      try {
        const { width, height } = await dimensions(got.buf)
        if (width < MIN_MEDIA_SIDE && height < MIN_MEDIA_SIDE) continue
        found.push({ url: u, buf: got.buf, width, height })
      } catch { /* not a decodable image (e.g. an html share page) */ }
    }

    const newest = found[found.length - 1]
    const diff = { changedPct: null, changed: null, dhashHamming: null, comparedWith: 'none' }
    if (newest && baseline) {
      if (/^[0-9a-f]{16}$/i.test(baseline)) {
        diff.dhashHamming = hammingHex(await hashHex(newest.buf), baseline)
        diff.changed = diff.dhashHamming > 0
        diff.comparedWith = 'baseline-hash'
        diff.note = 'a hash baseline gives dhashHamming only; pass a file path for changedPct.'
      } else if (fs.existsSync(baseline)) {
        Object.assign(diff, await compare(fs.readFileSync(baseline), newest.buf), { comparedWith: 'baseline-file' })
        diff.changed = diff.changedPct >= CHANGED_THRESHOLD_PCT
      } else {
        diff.note = `baseline not found: ${baseline}`
      }
    } else if (found.length >= 2) {
      Object.assign(diff, await compare(found[found.length - 2].buf, newest.buf), { comparedWith: 'previous-image' })
      diff.changed = diff.changedPct >= CHANGED_THRESHOLD_PCT
    } else if (newest) {
      diff.note = 'only one image in the thread; pass baseline to compare across turns.'
    }

    const picked = which === 'all' ? found : newest ? [newest] : []
    const imagesOut = []
    const imageBuffers = []
    for (const img of picked) {
      const png = await toPng(img.buf, maxSize)
      imageBuffers.push(png.buffer)
      imagesOut.push({
        url: img.url.startsWith('blob:') ? 'blob' : img.url,
        sourceWidth: img.width, sourceHeight: img.height,
        width: png.width, height: png.height, bytes: png.bytes,
        hash: await hashHex(img.buf),
      })
    }
    return { imageCount: found.length, images: imagesOut, imageBuffers, ...diff }
  }

  /** Fetch a media URL's bytes, in the page first (blob: URLs, cookie-authed http), then from Node. */
  async _fetchBytes(u) {
    // Originals captured from the image viewer, keyed by the in-thread preview blob URL (_openOriginals).
    if (this._originals.has(u)) return this._originals.get(u)
    const p = this.page
    if (p && !p.isClosed()) {
      const r = await p.evaluate(async (url) => {
        try {
          const res = await fetch(url)
          const bytes = new Uint8Array(await res.arrayBuffer())
          let s = ''
          const CH = 0x8000
          for (let i = 0; i < bytes.length; i += CH) s += String.fromCharCode.apply(null, bytes.subarray(i, i + CH))
          return { ok: res.ok, status: res.status, mime: res.headers.get('content-type') || '', b64: btoa(s) }
        } catch (e) { return { ok: false, error: String(e) } }
      }, u)
      if (r && r.ok && r.b64) return { buf: Buffer.from(r.b64, 'base64'), mime: r.mime }
      if (r && r.error && u.startsWith('blob:')) throw new Error(r.error)
    }
    const res = await fetch(u, { signal: AbortSignal.timeout(ATTACH_FETCH_TIMEOUT_MS) })
    if (!res.ok) throw new Error(`HTTP ${res.status}`)
    return { buf: Buffer.from(await res.arrayBuffer()), mime: res.headers.get('content-type') || '' }
  }

  async downloadMedia(urls, dir) {
    return this._serial(() => this._downloadMedia(urls, dir))
  }

  /**
   * [minWidth]: images narrower than this are flagged `preview: true` (not the original). [resize] = {width, height,
   * fit ('cover' default | 'contain' | 'inside'), format ('png' | 'webp' | 'jpg')}: also write a resized copy
   * (`resized` field) so callers get the exact size they need (1080x1920 wallpaper, 512 icon…) from the original.
   */
  async _downloadMedia(urls, dir, { minWidth = PREVIEW_MAX_SIDE, resize } = {}) {
    const outDir = dir || path.join(__dirname, 'downloads')
    fs.mkdirSync(outDir, { recursive: true })
    const saved = []
    for (const u of urls) {
      try {
        const { buf, mime } = await this._fetchBytes(u)
        const ext = mime.includes('mp4') ? '.mp4' : mime.includes('webm') ? '.webm' : mime.includes('webp') ? '.webp'
          : mime.includes('png') ? '.png' : (mime.includes('jpeg') || mime.includes('jpg')) ? '.jpg' : mime.includes('gif') ? '.gif' : ''
        let name = 'media'
        try { name = decodeURIComponent(new URL(u).pathname.split('/').pop() || 'media') } catch { /* blob: -> uuid */ }
        if (!path.extname(name)) name += ext || '.bin'
        const dest = path.join(outDir, `${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 6)}-${name}`)
        fs.writeFileSync(dest, buf)
        const entry = { url: u.startsWith('blob:') ? 'blob' : u, file: dest, bytes: buf.length, mime }
        if (/^image\//i.test(mime)) {
          try {
            const { width, height } = await dimensions(buf)
            Object.assign(entry, { width, height })
            if (Math.max(width, height) < minWidth) entry.preview = true
            if (resize && (resize.width || resize.height)) entry.resized = await resizeTo(buf, dest, resize)
          } catch { /* not decodable */ }
        }
        saved.push(entry)
      } catch (e) {
        saved.push({ url: u.startsWith('blob:') ? 'blob' : u, error: String((e && e.message) || e) })
      }
    }
    return { dir: outDir, saved }
  }

  /** Diagnostic: dump transcript HTML so selectors can be re-verified. */
  async dumpDom(maxChars = 20000) {
    return this._serial(() => this._dumpDom(maxChars))
  }

  async _dumpDom(maxChars = 20000) {
    const p = await this.requirePage()
    await this.gotoApp()
    const info = await p.evaluate((sels) => {
      const pick = (s) => document.querySelector(s)
      const log = pick('[role="log"]')
      const first = pick('[data-message-item]')
      const container = log || (first && first.parentElement) || document.body
      return {
        url: location.href,
        title: document.title,
        counts: {
          messages: document.querySelectorAll(sels.message).length,
          assistant: document.querySelectorAll(sels.assistant).length,
          user: document.querySelectorAll(sels.user).length,
          editor: document.querySelectorAll(sels.editor).length,
        },
        hasApproval: !!document.querySelector(sels.approvalStack),
        html: container.outerHTML,
      }
    }, SELECTORS)
    return { ...info, html: (info.html || '').slice(0, maxChars) }
  }

  /** Close this process's tabs and detach. The shared Chrome stays up for the other servers. */
  async close() {
    for (const p of [...this._tabs]) this._closeTab(p)
    this._tabs.clear()
    this._idle = []
    this._lastPage = null
    if (this.browser) await this.browser.close().catch(() => {}) // CDP-attached: disconnects only
    this.browser = null
    this.ctx = null
    return { ok: true, disconnected: true }
  }
}

export const driver = new MuseDriver()
process.on('exit', () => driver._releaseSlot()) // a dead pid's slot is reclaimed anyway; this frees it at once
export default driver
