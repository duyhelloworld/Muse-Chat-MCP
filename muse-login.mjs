#!/usr/bin/env node
// muse-login — sign in to muse.ai once, from a terminal, without an MCP client.
//
//   npx -y --allow-git=all -p github:duyhelloworld/Muse-Chat-MCP muse-login [timeoutSec]
//
// Opens the Muse Chrome (same profile as muse-server: MUSE_PROFILE_DIR) in a visible window, waits until the
// Meta sign-in is done, then exits. The MCP server's next call reads the same profile and is logged in.
import { driver } from './muse-driver.mjs'

const timeoutSec = Number(process.argv[2]) || 600
const keepAlive = setInterval(() => {}, 1000)
try {
  // logged out, the status navigation can abort on the sign-in redirect: treat any error as "not logged in"
  const before = await driver.status().catch(() => ({ loggedIn: false }))
  if (before.loggedIn) {
    console.log(`already logged in (viewer ${before.viewerId}), profile ${before.profileDir}`)
  } else {
    console.log(`sign in to Meta in the "Muse Chrome Login" window (waiting ${timeoutSec}s)…`)
    const r = await driver.login(timeoutSec * 1000)
    console.log(r.loggedIn ? `logged in (viewer ${r.viewerId})` : `not logged in: ${r.hint}`)
    process.exitCode = r.loggedIn ? 0 : 1
  }
} catch (e) {
  console.error(e.stack || e.message)
  process.exitCode = 1
} finally {
  clearInterval(keepAlive)
  process.exit()
}
