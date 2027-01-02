export {
  onWireResume,
  onWireBurst,
  onWireEnd,
  onWireLarge,
  onWireOpen,
  onWireHeld,
  onWireRelease,
  onWireUpload,
  onWirePosts,
  onWireConnection,
  onWireChat,
  onWirePresence,
}

import { Channel, Abort } from 'telefunc'
import { cleanupState } from '../../cleanup-state'
import { cutWireSockets } from '../../wire-sockets'
import { forgetServerAction, onServerAction } from '../../server-actions'
import { Tally, textMessage, binaryMessage, sendNumbered, tallyNumbered, type NumberedRun } from './wire-messages'
import { watchChannelMemory } from '../../channel-memory'

/**
 * Each end sends `count` numbered messages as text and as binary, awaiting each send; the server drops the page's
 * connections halfway through each direction, once after its own send of count/2 and once on receiving the page's.
 *
 * cleanupState: wireResume_<id> = the server's tally of what the page sent; wireResume_<id>_cut = the connections each drop cut.
 */
async function onWireResume(count: number) {
  const ch = new Channel<(message: string) => void, (message: string) => void>()
  const tally = new Tally({ alternating: true })
  const report = () => {
    cleanupState[`wireResume_${ch.id}`] = JSON.stringify(tally.state)
  }
  const cuts: number[] = []
  const cut = () => {
    cuts.push(cutWireSockets())
    cleanupState[`wireResume_${ch.id}_cut`] = JSON.stringify(cuts)
  }
  report()
  ch.listen((message) => {
    if (tally.text(message) === count / 2) cut()
    report()
  })
  ch.listenBinary((message) => {
    tally.binary(message)
    report()
  })
  ch.onOpen(async () => {
    for (let n = 0; n < count; n++) {
      await ch.send(textMessage(n))
      await ch.sendBinary(binaryMessage(n))
      if (n === count / 2) cut()
    }
  })
  return { channel: ch.client, channelId: ch.id }
}

/**
 * At server action wireBurst_<id>, a message of each of `sizes` bytes without awaiting them, each starting with its
 * index. The server drops the page's connections right after. At wireBurst_<id>_peak, it reports the most its channel
 * memory held since the burst.
 *
 * cleanupState: wireBurst_<id>_onOpen = 'true' once it opens; wireBurst_<id> = why a send was refused, if one was;
 * wireBurst_<id>_peak = the memory's peak (`ChannelMemoryPeak`), as JSON
 */
async function onWireBurst(sizes: number[], kind: 'text' | 'binary') {
  const ch = new Channel<never, string>()
  ch.onOpen(() => {
    cleanupState[`wireBurst_${ch.id}_onOpen`] = 'true'
  })
  onServerAction(`wireBurst_${ch.id}`, () => {
    const refused = (err: Error) => {
      cleanupState[`wireBurst_${ch.id}`] = err.message
    }
    const peak = watchChannelMemory()
    onServerAction(`wireBurst_${ch.id}_peak`, () => {
      cleanupState[`wireBurst_${ch.id}_peak`] = JSON.stringify(peak())
    })
    for (const [n, bytes] of sizes.entries()) {
      if (kind === 'text') void ch.send(String(n).padEnd(bytes)).catch(refused)
      else {
        const message = new Uint8Array(bytes)
        new DataView(message.buffer).setUint32(0, n)
        void ch.sendBinary(message).catch(refused)
      }
    }
    cutWireSockets()
  })
  return { channel: ch.client, channelId: ch.id }
}

/**
 * A channel the server closes or aborts at server action wireEnd_<id>_close or wireEnd_<id>_abort, after sending
 * `before` messages, or the page ends.
 *
 * cleanupState: wireEnd_<id>_onOpen = 'true' once it opens; wireEnd_<id>_onClose = 'none', 'abort:<value as JSON>' or the error's name; wireEnd_<id>_close = what the server's close() resolved to.
 */
async function onWireEnd(before: number) {
  const ch = new Channel<never, (message: string) => void>()
  const sendBefore = () => {
    for (let n = 0; n < before; n++) void ch.send(`m${n}`)
  }
  ch.onOpen(() => {
    cleanupState[`wireEnd_${ch.id}_onOpen`] = 'true'
  })
  ch.onClose((err) => {
    cleanupState[`wireEnd_${ch.id}_onClose`] = describeEnd(err)
    // The one of the two a test didn't run.
    forgetServerAction(`wireEnd_${ch.id}_close`)
    forgetServerAction(`wireEnd_${ch.id}_abort`)
  })
  onServerAction(`wireEnd_${ch.id}_close`, async () => {
    sendBefore()
    cleanupState[`wireEnd_${ch.id}_close`] = (await ch.close())?.name ?? 'clean'
  })
  onServerAction(`wireEnd_${ch.id}_abort`, () => {
    sendBefore()
    ch.abort({ by: 'server' })
  })
  return { channel: ch.client, channelId: ch.id }
}

function describeEnd(err: Error | null): string {
  if (!err) return 'none'
  if (err instanceof Abort) return `abort:${JSON.stringify(err.abortValue)}`
  return err.name
}

/** A channel the server sends one text message of `bytes` on as it opens. */
async function onWireLarge(bytes: number) {
  const ch = new Channel<never, (message: string) => void>()
  ch.onOpen(() => {
    void ch.send('x'.repeat(bytes))
  })
  return { channel: ch.client }
}

async function onWireOpen() {
  return new Channel<never, never>().client
}

/** A channel the server sends `first <n>` on as it opens. cleanupState: wireHeld_<run> = how many closed without an error,
 *  wireHeldKept_<run> = how many messages the run's channels got. */
async function onWireHeld(run: string, n: number) {
  const ch = new Channel<(message: string) => void, (message: string) => void>()
  ch.listen(() => {
    cleanupState[`wireHeldKept_${run}`] = String(Number(cleanupState[`wireHeldKept_${run}`] ?? 0) + 1)
  })
  ch.onOpen(() => {
    void ch.send(`first ${n}`)
  })
  ch.onClose((err) => {
    if (!err) cleanupState[`wireHeld_${run}`] = String(Number(cleanupState[`wireHeld_${run}`] ?? 0) + 1)
  })
  return ch.client
}

/**
 * A channel the server sends `count` messages on as it opens, and holds by a WeakRef only.
 *
 * Server action wireRelease_<id> sets cleanupState wireRelease_<id> to 'released' once the server let it go, else 'held'.
 */
async function onWireRelease(count: number) {
  const ch = new Channel<never, (message: string) => void>()
  ch.onOpen(() => {
    for (let n = 0; n < count; n++) void ch.send(`m${n}`)
  })
  reportRelease(ch.id, new WeakRef(ch))
  return { channel: ch.client, channelId: ch.id }
}

// Apart from onWireRelease: a closure made there would share the scope that holds the channel.
function reportRelease(id: string, channel: WeakRef<object>) {
  // A test polls it.
  onServerAction(
    `wireRelease_${id}`,
    () => {
      cleanupState[`wireRelease_${id}`] = channel.deref() ? 'held' : 'released'
    },
    { once: false },
  )
}

/** A channel the page sends numbered text on. cleanupState: wireUpload_<id> = the server's tally. */
async function onWireUpload() {
  const ch = new Channel<(message: string) => void, never>()
  const tally = new Tally()
  ch.listen((message) => {
    tally.text(message)
    cleanupState[`wireUpload_${ch.id}`] = JSON.stringify(tally.state)
  })
  return { channel: ch.client, channelId: ch.id }
}

/** A channel that carries `run`: the server sends it as the channel opens, or answers it with what arrived. */
async function onWirePosts(run: NumberedRun) {
  const ch = new Channel<never, (arrived: string) => void>()
  if (run.from === 'server') ch.onOpen(() => void sendNumbered(ch, run))
  else tallyNumbered(ch, run.count, (arrived) => void ch.send(JSON.stringify(arrived)))
  return { channel: ch.client }
}

/** cleanupState: wireConnection_<id> = what the server end saw: 'start' (before open), 'open', 'disconnect', 'reconnect', 'close',
 *  each with isConnected, and 'change', with isClosed and isConnected. */
async function onWireConnection() {
  const ch = new Channel<never, never>()
  const events: string[] = []
  const report = (event: string) => {
    events.push(`${event}:${ch.isConnected}`)
    cleanupState[`wireConnection_${ch.id}`] = JSON.stringify(events)
  }
  report('start')
  ch.onOpen(() => report('open'))
  ch.onDisconnect(() => report('disconnect'))
  ch.onReconnect(() => report('reconnect'))
  ch.onClose(() => report('close'))
  ch.onChange(() => report(`change:${ch.isClosed}`))
  return { channel: ch.client, channelId: ch.id }
}

/** A chat whose server saves each message before acknowledging it, and ends the chat while a save is pending.
 *  Server actions: wireChat_<id>_close, _check (records isConnected), _saved (the database finishes the save).
 *  cleanupState: wireChat_<id> = what the server end saw: 'open', 'message', 'check' ('closing' once a close started), 'disconnect', 'reconnect', 'close', each with isConnected. */
async function onWireChat() {
  const ch = new Channel<(message: string) => Promise<string>, never>()
  const events: string[] = []
  const report = (event: string) => {
    events.push(`${event}:${ch.isConnected}`)
    cleanupState[`wireChat_${ch.id}`] = JSON.stringify(events)
  }
  let saved!: () => void
  const save = new Promise<void>((resolve) => (saved = resolve))
  onServerAction(`wireChat_${ch.id}_saved`, () => saved())
  onServerAction(`wireChat_${ch.id}_close`, () => void ch.close({ timeout: 60_000 }))
  // A test polls it.
  onServerAction(`wireChat_${ch.id}_check`, () => report(ch.isClosed ? 'closing' : 'check'), { once: false })
  ch.listen(async (message) => {
    report('message')
    await save
    return `saved:${message}`
  })
  ch.onOpen(() => report('open'))
  ch.onDisconnect(() => report('disconnect'))
  ch.onReconnect(() => report('reconnect'))
  ch.onClose(() => {
    report('close')
    for (const action of ['saved', 'close', 'check']) forgetServerAction(`wireChat_${ch.id}_${action}`)
  })
  return { channel: ch.client, channelId: ch.id }
}

const sessions = new Set<string>()

/** A member's channel that saves whether they're online, and ends once they signed out; cleanupState:
 *  wirePresence_<id> = the status the database holds. */
async function onWirePresence() {
  const ch = new Channel<never, never>()
  const database = connectToDatabase()
  const session = crypto.randomUUID()
  sessions.add(session)
  // The member signs out on another device.
  onServerAction(`wirePresence_${ch.id}_signOut`, () => sessions.delete(session))
  ch.onDisconnect(async () => {
    await database.saveStatus(ch.id, 'away')
  })
  ch.onReconnect(async () => {
    if (!(await isSignedIn(session))) throw Abort({ reason: 'signed out' })
    await database.saveStatus(ch.id, 'online')
  })
  return { channel: ch.client, channelId: ch.id }
}

async function isSignedIn(session: string) {
  return sessions.has(session)
}

/** A database that is unavailable for the first write. */
function connectToDatabase() {
  let connected = false
  return {
    async saveStatus(memberId: string, status: string) {
      if (!connected) {
        connected = true
        throw new Error('Database unavailable')
      }
      cleanupState[`wirePresence_${memberId}`] = status
    },
  }
}
