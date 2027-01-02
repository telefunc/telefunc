export {
  onServerClose,
  onMixedForClose,
  onCloseGen,
  onIdleGen,
  onCloseStream,
  onCloseChannel,
  onKeptChannel,
  onChannelTheServerCloses,
  onAbortedChannel,
  onCloseUnreturned,
  onCloseFn,
  onCloseChannelOnClose,
  onCloseStreamAndChannelOnClose,
  onClosePassedFnOnClose,
  onGcPassedFnOnClose,
  onEditDocument,
}

import { EventEmitter } from 'node:events'
import { BroadcastChannel, Channel, getContext } from 'telefunc'
import { cleanupState } from '../../cleanup-state'
import { sleep } from '../../sleep'
import { keepReachable } from '../keepReachable'

async function* onServerClose() {
  const { close, signal } = getContext()
  yield 'snapshot'
  void close()
  await new Promise<void>((resolve) => signal.addEventListener('abort', () => resolve(), { once: true }))
}

// ── Targeted single-type telefunctions ─────────────────────────────

async function* onCloseGen(): AsyncGenerator<string> {
  try {
    cleanupState.closeGen = 'running'
    yield 'token-0'
    for (let i = 1; i < 1000; i++) {
      await sleep(1_000)
      yield `token-${i}`
    }
  } finally {
    cleanupState.closeGenFinallyRan = 'true'
  }
}

const updates = new EventEmitter()

async function onIdleGen(wakeOn: 'onClose' | 'signal', withChannel: boolean) {
  const context = getContext()
  let wake!: () => void
  const nextUpdate = new Promise<void>((resolve) => (wake = resolve))
  cleanupState.idleGenOnClose = '0'
  cleanupState.idleGenSignal = 'false'
  context.onClose(() => {
    cleanupState.idleGenOnClose = String(Number(cleanupState.idleGenOnClose) + 1)
    if (wakeOn === 'onClose') wake()
  })
  context.signal.addEventListener(
    'abort',
    () => {
      cleanupState.idleGenSignal = 'true'
      if (wakeOn === 'signal') wake()
    },
    { once: true },
  )

  const generator = (async function* () {
    updates.on('update', wake)
    cleanupState.idleGenListeners = String(updates.listenerCount('update'))
    try {
      yield 'snapshot'
      cleanupState.idleGenWaiting = 'true'
      // No timer or test-triggered update: only context closure can wake this wait.
      await nextUpdate
    } finally {
      updates.off('update', wake)
      cleanupState.idleGenListeners = String(updates.listenerCount('update'))
      cleanupState.idleGenFinally = 'true'
    }
  })()

  const channel = withChannel ? new Channel<(message: 'ping') => boolean, never>({ ack: true }) : null
  channel?.listen(() => context.signal.aborted)
  return { generator, channel: channel?.client ?? null }
}

async function onCloseStream(): Promise<ReadableStream<Uint8Array>> {
  cleanupState.closeStream = 'running'
  cleanupState.closeStreamCancelled = ''
  const encoder = new TextEncoder()
  let i = 0
  return new ReadableStream<Uint8Array>({
    async pull(controller) {
      if (i >= 1000) return controller.close()
      if (i > 0) await sleep(1_000)
      controller.enqueue(encoder.encode(`chunk-${i}`))
      i++
    },
    cancel() {
      cleanupState.closeStreamCancelled = 'true'
    },
  })
}

async function onCloseChannel() {
  const ch = new Channel<never, never>()
  cleanupState.closeChannel_onCloseErr = 'pending'
  ch.onClose((err) => {
    cleanupState.closeChannel_onCloseErr = err ? ((err as any).message ?? 'error') : 'none'
  })
  return ch.client
}

/** cleanupState: keptChannel = 'open' once its page's wire reached the server, then its onClose error's name, or 'none'. */
async function onKeptChannel() {
  const ch = new Channel<never, never>()
  cleanupState.keptChannel = 'pending'
  ch.onOpen(() => {
    cleanupState.keptChannel = 'open'
  })
  ch.onClose((err) => {
    cleanupState.keptChannel = err ? err.name : 'none'
  })
  return ch.client
}

/** cleanupState: channelTheServerCloses = 'closing' once the server's close() has the page's acknowledgement and its
 *  own cleanup ran, then what that close() resolved with: its error's name, or 'null'. */
async function onChannelTheServerCloses() {
  const ch = new Channel<never, never>()
  cleanupState.channelTheServerCloses = 'pending'
  ch.onOpen(() => void closeAndRecord())
  ch.onClose(() => {
    cleanupState.channelTheServerCloses = 'closing'
  })
  async function closeAndRecord() {
    const err = await ch.close({ timeout: 30_000 })
    cleanupState.channelTheServerCloses = err ? err.name : 'null'
  }
  return ch.client
}

async function onAbortedChannel() {
  const ch = new Channel<never, never>()
  ch.abort('before-return')
  return ch.client
}

/** Closes a `Channel` and a `BroadcastChannel` this telefunction never returns: how long each `close()` takes, and
 *  what its `onClose` receives. */
async function onCloseUnreturned() {
  const closeOf = async (channel: Channel<never, never> | BroadcastChannel) => {
    let onCloseErr = 'not-fired'
    channel.onClose((err) => {
      onCloseErr = err ? err.message : 'none'
    })
    const start = performance.now()
    await channel.close()
    return { ms: Math.round(performance.now() - start), onCloseErr }
  }
  return {
    channel: await closeOf(new Channel<never, never>()),
    broadcast: await closeOf(new BroadcastChannel({ key: `close-unreturned:${crypto.randomUUID()}` })),
  }
}

async function onCloseFn(callback: () => void) {
  callback()
  cleanupState.closeFn_cbCalled = 'true'
  return () => {
    cleanupState.closeFn_retFnCalled = 'true'
  }
}

async function onCloseChannelOnClose() {
  const ch = new Channel<never, never>()
  cleanupState.closeChannelOnClose_contextOnClose = 'not-fired'
  getContext().onClose(() => {
    cleanupState.closeChannelOnClose_contextOnClose =
      cleanupState.closeChannelOnClose_channelClosed ?? 'channel-still-open'
  })
  ch.onClose(() => {
    cleanupState.closeChannelOnClose_channelClosed = 'true'
  })
  return ch.client
}

async function onCloseStreamAndChannelOnClose() {
  const ch = new Channel<never, never>()
  cleanupState.closeStreamChannelOnClose_contextOnClose = 'not-fired'
  cleanupState.closeStreamChannelOnClose_streamDone = ''
  getContext().onClose(() => {
    cleanupState.closeStreamChannelOnClose_contextOnClose =
      cleanupState.closeStreamChannelOnClose_channelClosed ?? 'channel-still-open'
  })
  ch.onClose(() => {
    cleanupState.closeStreamChannelOnClose_channelClosed = 'true'
  })
  const encoder = new TextEncoder()
  const stream = new ReadableStream<Uint8Array>({
    pull(controller) {
      controller.enqueue(encoder.encode('only-chunk'))
      controller.close()
      cleanupState.closeStreamChannelOnClose_streamDone = 'true'
    },
  })
  return { stream, channel: ch.client }
}

/**
 * Client passes a function (backed by a request-side channel).
 * context.onClose should not fire until that channel closes.
 */
async function onClosePassedFnOnClose(callback: () => void) {
  cleanupState.closePassedFnOnClose_contextOnClose = 'not-fired'
  cleanupState.closePassedFnOnClose_callbackCalled = 'false'
  callback()
  cleanupState.closePassedFnOnClose_callbackCalled = 'true'
  const release = keepReachable(callback)
  getContext().onClose(() => {
    release()
    cleanupState.closePassedFnOnClose_contextOnClose = 'fired'
  })
}

/**
 * Client passes a function, then drops it without ever calling `close()`. The server neither
 * stores nor returns the callback, so once GC reclaims its stub the request-side channel must
 * close and `context.onClose` must fire — no explicit close from the client.
 * Regression test for holder-side GC cleanup of passed callbacks.
 */
async function onGcPassedFnOnClose(callback: () => void) {
  cleanupState.gcPassedFnOnClose_contextOnClose = 'not-fired'
  cleanupState.gcPassedFnOnClose_callbackCalled = 'false'
  callback()
  cleanupState.gcPassedFnOnClose_callbackCalled = 'true'
  getContext().onClose(() => {
    cleanupState.gcPassedFnOnClose_contextOnClose = 'fired'
  })
  // Deliberately returns nothing referencing `callback`: its server-side stub is now
  // unreachable and must be collectable.
  return { ok: true }
}

// ── Mixed ────────────────────────────────────────────────────────────

/**
 * Big mixed telefunction: takes a callback (passed fn) and returns
 * { generator, stream, channel, fn } (returned fn).
 * Tests that close(result) cleanly closes all value types in one shot.
 */
async function onMixedForClose(callback: (msg: string) => void) {
  // Call the passed-in callback — proves client→server→client function round-trip
  callback('hello-from-server')
  cleanupState.closeMixed_cbCalled = 'true'

  // Async generator — yields tokens 1 s apart; finally block tracks clean close
  const generator = (async function* (): AsyncGenerator<string> {
    try {
      cleanupState.closeMixed_gen = 'running'
      yield 'token-0'
      for (let i = 1; i < 1000; i++) {
        await sleep(1_000)
        yield `token-${i}`
      }
    } finally {
      cleanupState.closeMixed_genFinallyRan = 'true'
    }
  })()

  // ReadableStream — yields chunks 1 s apart; cancel callback tracks clean close
  cleanupState.closeMixed_stream = 'running'
  const encoder = new TextEncoder()
  let chunkI = 0
  const stream = new ReadableStream<Uint8Array>({
    async pull(controller) {
      if (chunkI >= 1000) return controller.close()
      if (chunkI > 0) await sleep(1_000)
      controller.enqueue(encoder.encode(`chunk-${chunkI}`))
      chunkI++
    },
    cancel() {
      cleanupState.closeMixed_streamCancelled = 'true'
    },
  })

  // Channel — close(result) closes it cleanly; onClose tracks no-error close
  const ch = new Channel<never, never>()
  cleanupState.closeMixed_channel_onCloseErr = 'pending'
  ch.onClose((err) => {
    cleanupState.closeMixed_channel_onCloseErr = err ? ((err as any).message ?? 'error') : 'none'
  })

  // Returned function — callable by client; close(result) closes its backing channel
  const fn = () => {
    cleanupState.closeMixed_retFnCalled = 'true'
  }

  return { generator, stream, channel: ch.client, fn }
}

/** Opens the document for editing, releasing its lock once the request is over. */
async function onEditDocument() {
  getContext().onClose(async () => {
    await releaseLock()
  })
  return { text: 'Draft' }
}

/** The lock server is down. */
async function releaseLock() {
  throw new Error('Could not release the lock')
}
