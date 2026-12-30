// Download EVERY generated image of one thread (long threads are virtualised: muse_media only sees what is on screen).
// usage: node scripts/thread-images.mjs <threadUrl> <outDir> [minWidth=1000]   (attaches to the running Muse Chrome)
import { chromium } from 'playwright-core'
import fs from 'node:fs'
import path from 'node:path'
import crypto from 'node:crypto'
const [url, dir, min = '1000'] = process.argv.slice(2)
fs.mkdirSync(dir, { recursive: true })
const b = await chromium.connectOverCDP(process.env.MUSE_CDP || 'http://127.0.0.1:9333')
// background tab: never raises the window or takes the user's focus, even when the profile runs with a window (VPN)
const ctx = b.contexts()[0], cdp = await b.newBrowserCDPSession()
const opened = ctx.waitForEvent('page')
await cdp.send('Target.createTarget', { url: 'about:blank', background: true })
const p = await opened
const TILE = '[aria-label^="Open generated image"], [aria-label^="Mở hình ảnh đã tạo"], [aria-label^="Mở ảnh đã tạo"]'
const seen = new Set(), used = [], t0 = Date.now()
let n = 0
try {
  await p.goto(url, { waitUntil: 'domcontentloaded' })
  await p.waitForSelector(TILE, { timeout: 30000 })
  await p.waitForTimeout(2500)
  for (let idle = 0; idle < 4 && Date.now() - t0 < 75000; ) {
    const tiles = p.locator(TILE)
    let fresh = 0
    for (let i = (await tiles.count()) - 1; i >= 0; i--) {
      const t = tiles.nth(i)
      const label = await t.getAttribute('aria-label').catch(() => null)
      const src = await t.locator('img').first().getAttribute('src').catch(() => null)
      if (!src || seen.has(label)) continue
      // Original already in the thread: take it. Otherwise open the viewer and wait for an original not seen before.
      const grab = (fromTile) => t.evaluate(async (e, [m, used, tile]) => {
        const pool = tile ? [...e.querySelectorAll('img')] : [...document.querySelectorAll('img[src^="blob:"]')].filter((x) => !x.closest('[data-message-role]'))
        const im = pool.find((x) => Math.max(x.naturalWidth, x.naturalHeight) >= m && !used.includes(x.src))
        if (!im) return null
        const u = new Uint8Array(await (await fetch(im.src)).arrayBuffer()); let s = ''
        for (let i = 0; i < u.length; i += 32768) s += String.fromCharCode(...u.subarray(i, i + 32768))
        return { src: im.src, data: btoa(s) }
      }, [+min, used, fromTile]).catch(() => null)
      let r = await grab(true)
      if (!r) {
        await t.evaluate((e) => e.click()).catch(() => {})
        for (let k = 0; k < 24 && !r; k++) { await p.waitForTimeout(250); r = await grab(false) }
        await p.keyboard.press('Escape'); await p.waitForTimeout(350)
      }
      if (r) { used.push(r.src); seen.add(label) }
      const got = r && r.data
      if (!got) { console.log('no original for', label); continue }
      const buf = Buffer.from(got, 'base64'), h = crypto.createHash('sha1').update(buf).digest('hex').slice(0, 10)
      if (!fs.readdirSync(dir).some((f) => f.includes(h))) { fs.writeFileSync(path.join(dir, `${String(++n).padStart(2, '0')}_${h}.webp`), buf); fresh++; console.log(n, h, (label || '').slice(0, 80)) }
    }
    const moved = await p.evaluate((sel) => {
      let e = document.querySelector(sel)
      while (e && !(e.scrollHeight > e.clientHeight + 50 && /auto|scroll/.test(getComputedStyle(e).overflowY))) e = e.parentElement
      e = e || document.scrollingElement; const y = e.scrollTop; e.scrollTop = y - e.clientHeight * 0.7; return Math.abs(e.scrollTop - y)
    }, TILE).catch(() => 0)
    await p.waitForTimeout(900)
    idle = fresh || Math.abs(moved) > 5 ? 0 : idle + 1
  }
} finally { await p.close(); await b.close().catch(() => {}) }
console.log('saved', n)
