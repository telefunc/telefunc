export {
  onChannelInit,
  onChannelAbortTest,
  onChannelAbortUnsendable,
  onChannelCounted,
  onChannelPerSendAck,
  onChannelHookInstrument,
  onChannelBinary,
  onChannelClientAbortInstrument,
  onChannelMulti,
  onChannelAckListenerAbort,
  onChannelListenerAbortHolds,
  onChannelLateAnswerHolds,
  onChannelHeldBytes,
  onChannelAckListenerBug,
  onChannelClientAckListenerBug,
  onChannelServerPendingAckAbort,
  onChannelAbortThenSend,
  onChannelPendingAckAbort,
  onChannelClientAbortThenSend,
  onChannelClientPendingAckCloseReconnect,
  onChannelClientPendingAckClose,
  onChannelPeerShorterClose,
  onChannelLongerCloseAfterPeer,
  onChannelServerPendingAckCloseReconnectOpen,
  onChannelUpstreamReconnect,
  onChannelNoListenerAckServer,
  onChannelNoListenerAckClient,
  onChannelShieldClient,
  onChannelShieldServerAck,
  onChannelSelfRemovingListener,
  onChannelSendOrder,
  onChannelUnserializableAnswer,
  onChannelOversize,
  onChannelHeldBinary,
  onChannelUnattachedFlood,
  onChannelEndedValues,
  onChannelSlowLink,
  onChannelBinaryBurst,
  onChannelPaced,
  onChannelTextBurst,
  onChannelOpenBurst,
  onChannelSmallPush,
  onChannelManyListeners,
  onChannelLinkShare,
  onChannelSlowUplink,
  onChannelPublishesBehind,
  onChannelLossyTicker,
  onChannelLossySends,
  onChannelLossyFromPage,
  onChannelAcksWaiting,
  onChannelsQueuedBeforeReturn,
  onChannelAcrossFlip,
  onPublishAcrossFlip,
  onChannelOpenAnswer,
  onChannelOpenHello,
  onChannelConfigChecks,
  onChannelBudgets,
  onChannelAwaitedFromOffline,
  onChannelOfflineBudgets,
  onChannelAtLimit,
  onChannelOwnBytes,
  onChannelCreditFailure,
  onChannelAckOwnership,
  onChannelApiProbe,
  onChannelIteratorAck,
  onChannelLateCallbacks,
  onChannelOpenAbort,
  onChannelLateOpenAbort,
}

import { prepareIteratorAck, sendIteratorAck, type IteratorAckOptions } from './iteratorAckProbe'
import { sendOwnBytes, listenOwnBytesAlone, listenOwnBytesBeside } from './ownBytesProbe'

import { Channel, Abort, Broadcast, BroadcastChannel, NetworkError, config } from 'telefunc'
import { cleanupState } from '../../cleanup-state'
import { cutWireSockets } from '../../wire-sockets'
import { onServerAction, forgetServerAction } from '../../server-actions'

type ServerMessage = { type: 'tick'; count: number } | { type: 'echo'; text: string } | { type: 'welcome' }
type ClientMessage = { type: 'ping' } | { type: 'echo'; text: string }
type Ack = string
type ClientToServer = (msg: ClientMessage) => Ack
type ServerToClient = (msg: ServerMessage) => Ack
type CloseError = { message?: string; abortValue?: unknown } | undefined

function exerciseChannelTypeApi() {
  const ch = new Channel<(msg: string) => undefined, (msg: number) => Promise<void>>({ ack: true })

  const ackFromClient: Promise<void> = ch.send(1)
  void ackFromClient

  ch.listen((msg) => {
    const text: string = msg
    void text
    return undefined
  })

  const oneWay = new Channel<never, (msg: string) => void>()
  const ackFromServer: Promise<void> = oneWay.send('hello', { ack: true })
  void ackFromServer
}

function formatCloseError(err: CloseError): string {
  if (!err) return 'none'
  if (err instanceof Abort) return `abort:${JSON.stringify(err.abortValue)}`
  return err.message ?? 'unknown'
}

async function onChannelInit() {
  const ch = new Channel<ClientToServer, ServerToClient>({ ack: true })
  // A send the channel's end rejects: closed, aborted, or its connection gone (its page left, or lost).
  const swallowClosedChannel = (err: any) => {
    if (ch.isClosed && (err?.name === 'ChannelClosedError' || err instanceof Abort || err instanceof NetworkError))
      return
    throw err
  }

  ch.onClose(() => {
    clearInterval(intervalId)
    console.log('[server] channel closed')
  })
  ch.onOpen(() => {
    console.log('[server] channel opened')
  })

  ch.listen((msg) => {
    console.log('[server] received:', msg)
    if (msg.type === 'echo') {
      void ch.send({ type: 'echo', text: msg.text }).catch(swallowClosedChannel)
    }
    if (msg.type === 'ping') {
      void ch.send({ type: 'welcome' }).catch(swallowClosedChannel)
    }
    // Return ack value to the client
    return `server-ack:${msg.type}`
  })

  let count = 0
  const intervalId = setInterval(async () => {
    const n = ++count
    try {
      const ack = await ch.send({ type: 'tick', count: n })
      console.log(`[server] tick #${n} acked by client:`, ack)
    } catch (err: any) {
      swallowClosedChannel(err)
    }
  }, 1000)

  return {
    channel: ch.client,
    serverTime: Date.now(),
  }
}

/**
 * Creates a channel that the server aborts (with a structured value) after a short delay.
 * Tests: server-side abort(value) -> client onClose receives { isAbort: true, abortValue }.
 */
async function onChannelAbortTest() {
  const ch = new Channel<never, (msg: string) => void>()
  setTimeout(() => {
    ch.abort({ reason: 'test-abort', code: 42 })
  }, 400)
  return { channel: ch.client }
}

/** A channel whose server writes each message it gets to `cleanupState[`counted_${id}`]`, in order, and answers it. */
async function onChannelCounted() {
  const ch = new Channel<(msg: string) => string, never>()
  const id = crypto.randomUUID()
  const got: string[] = []
  ch.listen((msg) => {
    got.push(msg)
    cleanupState[`counted_${id}`] = JSON.stringify(got)
    return `ack:${msg}`
  })
  return { id, channel: ch.client }
}

/** A channel the server aborts, before or once its page opened it, with a reason it can't send: one JSON can't hold, or
 *  one past the 320 MiB a channel holds by default (`maxChannelMemory`). `cleanupState[`abortUnsendable_${id}`]` says what the `abort()` call did. */
async function onChannelAbortUnsendable(reason: 'circular' | 'oversize', beforeOpen: boolean) {
  const ch = new Channel<never, never>()
  const id = crypto.randomUUID()
  const abort = () => {
    const circular: { self?: unknown } = {}
    circular.self = circular
    try {
      ch.abort(reason === 'circular' ? circular : 'x'.repeat(320 * 1024 * 1024 + 1))
      cleanupState[`abortUnsendable_${id}`] = 'returned'
    } catch (err) {
      cleanupState[`abortUnsendable_${id}`] = `threw ${err instanceof Error ? err.constructor.name : typeof err}`
    }
  }
  if (beforeOpen) abort()
  else ch.onOpen(abort)
  return { id, channel: ch.client }
}

/**
 * Creates a channel WITHOUT channel-wide ack mode.
 * Server listener returns an ack string so the client can test per-send { ack: true }.
 */
async function onChannelPerSendAck() {
  const ch = new Channel<(msg: string) => string, (msg: string) => void>()
  ch.listen((msg) => `ack:${msg}`)
  return { channel: ch.client }
}

/**
 * Full hook instrumentation channel.
 *
 * Server tracks onOpen/onClose in cleanupState (keyed by channel ID).
 * Server also sends a { type: 'server-hook', hook } message to the client when onOpen fires,
 * so the client can react in-band without polling.
 *
 * cleanupState keys:
 *   hook_<id>_serverOnOpen  = 'false' | 'true'
 *   hook_<id>_serverOnClose = 'false' | 'true'
 *   hook_<id>_serverOnCloseErr = 'none' | 'abort:<json>' | error message
 */
type HookServerMsg = { type: 'server-hook'; hook: string }

async function onChannelHookInstrument() {
  const ch = new Channel<never, (msg: HookServerMsg) => void>()
  const id = ch.id

  cleanupState[`hook_${id}_serverOnOpen`] = 'false'
  cleanupState[`hook_${id}_serverOnClose`] = 'false'
  cleanupState[`hook_${id}_serverOnCloseErr`] = 'none'

  ch.onOpen(() => {
    cleanupState[`hook_${id}_serverOnOpen`] = 'true'
    // Notify client in-band so it knows onOpen fired and can proceed to close
    ch.send({ type: 'server-hook', hook: 'onOpen' })
  })

  ch.onClose((err) => {
    cleanupState[`hook_${id}_serverOnClose`] = 'true'
    cleanupState[`hook_${id}_serverOnCloseErr`] = formatCloseError(err as CloseError)
  })

  return { channel: ch.client, channelId: id }
}

/**
 * Binary echo channel: server echoes back every binary frame it receives.
 * Used to test sendBinary/listenBinary round-trip with byte-exact verification.
 */
async function onChannelBinary() {
  const ch = new Channel()
  ch.listenBinary((data) => {
    ch.sendBinary(data)
  })
  return { channel: ch.client }
}
/**
 * Tracks server-side onClose after a client-initiated abort.
 * cleanupState keys:
 *   clientAbort_<id>_serverOnClose = 'false' | 'true'
 *   clientAbort_<id>_serverOnCloseErr = 'pending' | 'none' | 'abort:<json>' | error message
 */
async function onChannelClientAbortInstrument() {
  const ch = new Channel()
  const id = ch.id
  cleanupState[`clientAbort_${id}_serverOnClose`] = 'false'
  cleanupState[`clientAbort_${id}_serverOnCloseErr`] = 'pending'
  ch.onClose((err) => {
    cleanupState[`clientAbort_${id}_serverOnClose`] = 'true'
    cleanupState[`clientAbort_${id}_serverOnCloseErr`] = formatCloseError(err as CloseError)
  })
  return { channel: ch.client, channelId: id }
}

/**
 * Channel whose listener throws Abort when it receives an ack message.
 * Used to verify that a pending `send({ ack: true })` promise rejects with
 * { isAbort: true, abortValue } when the server listener aborts mid-ack.
 */
async function onChannelAckListenerAbort() {
  const ch = new Channel<(msg: string) => void, never>()
  ch.listen(() => {
    throw Abort({ reason: 'listener-abort', code: 7 })
  })
  return { channel: ch.client }
}

type HeldBytesState = { channel: object | undefined; lateAnswer: Promise<void> }
declare global {
  /** What `onChannelHeldBytes` reads of the channel a row made, once a listener's late answer went. */
  var telefuncHeldBytesState: HeldBytesState | undefined
}
const heldBytesState = (globalThis.telefuncHeldBytesState ??= { channel: undefined, lateAnswer: Promise.resolve() })

/** A listener's `Abort` ends the channel from inside the delivery of the message it got. */
async function onChannelListenerAbortHolds() {
  const ch = new Channel<(msg: string) => void, never>()
  ch.listen(() => {
    throw Abort('stop')
  })
  heldBytesState.channel = ch
  return { channel: ch.client }
}

/** A listener that answers `late` once its page left. */
async function onChannelLateAnswerHolds() {
  const ch = new Channel<(msg: string) => string, never>()
  const closed = new Promise<void>((resolve) => ch.onClose(() => resolve()))
  const { promise: lateAnswer, resolve: markAnswered } = Promise.withResolvers<void>()
  heldBytesState.lateAnswer = lateAnswer
  ch.listen(async (msg) => {
    if (msg !== 'late') return msg
    await closed
    setTimeout(markAnswered)
    return msg
  })
  heldBytesState.channel = ch
  return { channel: ch.client }
}

async function onChannelHeldBytes() {
  await heldBytesState.lateAnswer
  const { channel } = heldBytesState
  if (!channel) throw new Error('No channel held bytes yet')
  const heldBytes = (channel as { _memory?: { heldBytes?: unknown } })._memory?.heldBytes
  if (typeof heldBytes !== 'number') throw new Error('Expected a server channel')
  return heldBytes
}

async function onChannelAckListenerBug() {
  const ch = new Channel<(msg: string) => string, never>()
  ch.listen((msg) => {
    if (msg === 'bug') throw new Error('server-listener-bug')
    return `ack:${msg}`
  })
  return { channel: ch.client }
}

async function onChannelClientAckListenerBug() {
  const ch = new Channel<never, (msg: string) => string>()
  const id = ch.id
  cleanupState[`clientAckBug_${id}_rejected`] = 'false'
  cleanupState[`clientAckBug_${id}_followupAck`] = 'pending'

  ch.onOpen(async () => {
    try {
      await ch.send('bug', { ack: true })
    } catch {
      cleanupState[`clientAckBug_${id}_rejected`] = 'true'
    }

    try {
      const ack = await ch.send('ok', { ack: true })
      cleanupState[`clientAckBug_${id}_followupAck`] = String(ack)
    } catch (err: any) {
      cleanupState[`clientAckBug_${id}_followupAck`] = err?.message ?? err?.name ?? 'unknown'
    }
  })

  return { channel: ch.client, channelId: id }
}

/**
 * Tests concurrent pending ack rejection on the server side.
 *
 * On open, server does `await ch.send(data, { ack: true })`. Before the
 * client can respond, the server calls `ch.abort()`. `shutdown()` must
 * reject the in-flight ack promise — verified via cleanupState.
 *
 * cleanupState keys:
 *   serverPendingAck_<id>_rejected  = 'false' | 'true'
 *   serverPendingAck_<id>_isAbort   = 'false' | 'true'
 */
async function onChannelServerPendingAckAbort() {
  const ch = new Channel<never, (msg: string) => void>()
  const id = ch.id

  cleanupState[`serverPendingAck_${id}_rejected`] = 'false'
  cleanupState[`serverPendingAck_${id}_isAbort`] = 'false'

  ch.onOpen(async () => {
    // Abort before the client can ack
    setTimeout(() => ch.abort({ reason: 'abort-while-ack-pending' }), 30)
    try {
      await ch.send('awaiting-ack', { ack: true })
    } catch (err: any) {
      cleanupState[`serverPendingAck_${id}_rejected`] = 'true'
      cleanupState[`serverPendingAck_${id}_isAbort`] = err instanceof Abort ? 'true' : 'false'
    }
  })

  return { channel: ch.client, channelId: id }
}

/**
 * Case 1: abort() then send() — send() must throw ChannelClosedError synchronously.
 *
 * cleanupState keys:
 *   abortThenSend_<id>_thrown       = 'false' | 'true'
 *   abortThenSend_<id>_isClosedErr  = 'false' | 'true'
 */
async function onChannelAbortThenSend() {
  const ch = new Channel<never, (msg: string) => void>()
  const id = ch.id
  cleanupState[`abortThenSend_${id}_thrown`] = 'false'
  cleanupState[`abortThenSend_${id}_isClosedErr`] = 'false'

  ch.onOpen(() => {
    ch.abort({ reason: 'abort-before-send' })
    try {
      ch.send('test', { ack: true })
    } catch (err: any) {
      cleanupState[`abortThenSend_${id}_thrown`] = 'true'
      cleanupState[`abortThenSend_${id}_isClosedErr`] = err?.message === 'Channel is closed' ? 'true' : 'false'
    }
  })

  return { channel: ch.client, channelId: id }
}

/**
 * Case 2: const p = send() → abort() → await p — promise must reject with abort semantics.
 *
 * cleanupState keys:
 *   pendingAbort_<id>_rejected        = 'false' | 'true'
 *   pendingAbort_<id>_isAbortErr      = 'false' | 'true'
 */
async function onChannelPendingAckAbort() {
  const ch = new Channel<never, (msg: string) => void>()
  const id = ch.id
  cleanupState[`pendingAbort_${id}_rejected`] = 'false'
  cleanupState[`pendingAbort_${id}_isAbortErr`] = 'false'

  ch.onOpen(async () => {
    const p = ch.send('awaiting-ack', { ack: true })
    ch.abort({ reason: 'abort-during-send', code: 99 })
    try {
      await p
    } catch (err: any) {
      cleanupState[`pendingAbort_${id}_rejected`] = 'true'
      cleanupState[`pendingAbort_${id}_isAbortErr`] = err instanceof Abort ? 'true' : 'false'
    }
  })

  return { channel: ch.client, channelId: id }
}

/**
 * Minimal channel for client-side abort-then-send test.
 * The client connects, calls abort() then send() to verify ChannelClosedError is thrown.
 */
async function onChannelClientAbortThenSend() {
  const ch = new Channel<(msg: string) => void, never>()
  return { channel: ch.client }
}

/**
 * Minimal channel for client-side pending-ack close test.
 * The client connects, calls send({ ack: true }) to create a pending ack, then close().
 * With graceful close semantics, the pending send waits for an ack until close timeout,
 * then rejects with ChannelClosedError carrying the timeout message.
 */
async function onChannelClientPendingAckClose() {
  const ch = new Channel<(msg: string) => void, never>()
  ch.listen(() => new Promise(() => {}))
  return { channel: ch.client }
}

/**
 * A close the page cuts short. The page sends a message with an ack the server never answers; the server tells the
 * page it closes and closes within 60 s, waiting on that ack; the page answers with a close within 1 s.
 * cleanupState keys:
 *   peerShorterClose_<id>_closeMs    = how long the server's close() took
 *   peerShorterClose_<id>_onCloseErr = 'none' | error message
 */
async function onChannelPeerShorterClose() {
  const ch = new Channel<(msg: string) => void, (msg: string) => void>()
  const id = ch.id
  ch.listen(() => {
    void ch.send('closing')
    const start = performance.now()
    void ch.close({ timeout: 60_000 }).then(() => {
      cleanupState[`peerShorterClose_${id}_closeMs`] = String(Math.round(performance.now() - start))
    })
    return new Promise(() => {})
  })
  ch.onClose((err) => {
    cleanupState[`peerShorterClose_${id}_onCloseErr`] = formatCloseError(err as CloseError)
  })
  return { channel: ch.client, channelId: id }
}

/**
 * Channel for reconnect-tolerant client close semantics.
 * The client may go offline, call send({ ack: true }) + close(), then reconnect.
 * The buffered ack request is delivered after reconcile, the server replies,
 * and the server observes a clean onClose.
 * cleanupState keys:
 *   clientClose_<id>_serverOnClose = 'false' | 'true'
 *   clientClose_<id>_serverOnCloseErr = 'pending' | 'none' | 'abort:<json>' | error message
 */
async function onChannelClientPendingAckCloseReconnect() {
  const ch = new Channel<(msg: string) => string, never>()
  const id = ch.id
  cleanupState[`clientClose_${id}_serverOnClose`] = 'false'
  cleanupState[`clientClose_${id}_serverOnCloseErr`] = 'pending'
  ch.listen((msg) => `ack:${msg}`)
  ch.onClose((err) => {
    cleanupState[`clientClose_${id}_serverOnClose`] = 'true'
    cleanupState[`clientClose_${id}_serverOnCloseErr`] = formatCloseError(err as CloseError)
  })
  return { channel: ch.client, channelId: id }
}

/**
 * A close() the page makes after the server's. The page asks the server to close within 1 s; the page's onClose never
 * settles, so its close lasts until its deadline, which its own close() within 60 s must not push back.
 */
async function onChannelLongerCloseAfterPeer() {
  const ch = new Channel<(msg: string) => void, never>()
  ch.listen(() => {
    void ch.close({ timeout: 1_000 })
  })
  return { channel: ch.client }
}

/**
 * Channel for reconnect-tolerant server-initiated close semantics.
 * After opening, the test runs the server action `serverClose_<id>` while the client is offline: the server sends with
 * `{ ack: true }` and closes. The buffered frames are replayed after reconnect; the client acks; both sides close
 * cleanly.
 *
 * cleanupState keys:
 *   serverClose_<id>_ackResult        = 'pending' | the client's answer | 'error'
 *   serverClose_<id>_closeResult      = 'pending' | 'clean' | the close's error name
 *   serverClose_<id>_serverOnCloseErr = 'pending' | 'none' | error message
 */
async function onChannelServerPendingAckCloseReconnectOpen() {
  const ch = new Channel<never, (msg: string) => string>()
  const id = ch.id
  cleanupState[`serverClose_${id}_closeResult`] = 'pending'
  cleanupState[`serverClose_${id}_serverOnCloseErr`] = 'pending'
  onServerAction(`serverClose_${id}`, () => {
    void recordAck(ch)
    // As long as the server keeps the channel for its page that went away (`reconnectTimeout`, 60 s): the page reconnects
    // once it is back, and a backoff step of up to 5 s later.
    void recordClose(ch, 60_000)
  })
  ch.onClose((err) => {
    forgetServerAction(`serverClose_${id}`)
    cleanupState[`serverClose_${id}_serverOnCloseErr`] = formatCloseError(err as CloseError)
  })
  return { channel: ch.client, channelId: id }
}

async function recordAck(ch: Channel<never, (msg: string) => string>) {
  cleanupState[`serverClose_${ch.id}_ackResult`] = 'pending'
  try {
    cleanupState[`serverClose_${ch.id}_ackResult`] = String(await ch.send('offline-close', { ack: true }))
  } catch {
    cleanupState[`serverClose_${ch.id}_ackResult`] = 'error'
  }
}

async function recordClose(ch: Channel<never, (msg: string) => string>, timeout: number) {
  const outcome = await ch.close({ timeout })
  cleanupState[`serverClose_${ch.id}_closeResult`] = outcome?.name ?? 'clean'
}

/**
 * Upstream reconnect test channel.
 *
 * The client sends sequential integers (1, 2, 3, …) via the client replay buffer.
 * The server counts them and detects any gap, proving exactly-once delivery in the
 * client→server direction across a reconnect.
 *
 * cleanupState keys:
 *   upstream_<id>_receivedCount  = number of messages received
 *   upstream_<id>_lastSeq        = last sequence value received
 *   upstream_<id>_hasGap         = 'true' if any value arrived out of order or skipped
 */
async function onChannelUpstreamReconnect() {
  const ch = new Channel<(msg: number) => void, never>()
  const id = ch.id
  cleanupState[`upstream_${id}_receivedCount`] = '0'
  cleanupState[`upstream_${id}_lastSeq`] = '0'
  cleanupState[`upstream_${id}_hasGap`] = 'false'

  let lastSeq = 0
  ch.listen((seq) => {
    const count = Number(cleanupState[`upstream_${id}_receivedCount`]) + 1
    cleanupState[`upstream_${id}_receivedCount`] = String(count)
    if (seq !== lastSeq + 1) {
      cleanupState[`upstream_${id}_hasGap`] = 'true'
    }
    lastSeq = seq
    cleanupState[`upstream_${id}_lastSeq`] = String(seq)
  })

  return { channel: ch.client, channelId: id }
}

/**
 * Returns two independent channels ticking at different rates with distinguishable values.
 *   channel1: sends 1, 2, 3, … every 200 ms
 *   channel2: sends 100, 200, 300, … every 500 ms
 * Used to verify ix-level multiplexing over a shared WS connection.
 */
async function onChannelMulti() {
  const ch1 = new Channel<never, (msg: number) => void>()
  const ch2 = new Channel<never, (msg: number) => void>()

  let n1 = 0
  const t1 = setInterval(() => ch1.send(++n1), 200)
  ch1.onClose(() => clearInterval(t1))

  let n2 = 0
  const t2 = setInterval(() => ch2.send((n2 += 100)), 500)
  ch2.onClose(() => clearInterval(t2))

  return { channel1: ch1.client, channel2: ch2.client }
}

/**
 * Server sends with ack but client has no listener.
 * The client should respond with an error, rejecting the server's send.
 */
async function onChannelNoListenerAckServer() {
  const ch = new Channel<never, (msg: string) => string>()
  const id = ch.id

  cleanupState[`noListenerAck_server_${id}_rejected`] = 'false'
  cleanupState[`noListenerAck_server_${id}_errMsg`] = ''

  ch.onOpen(async () => {
    try {
      await ch.send('hello', { ack: true })
    } catch (err: any) {
      cleanupState[`noListenerAck_server_${id}_rejected`] = 'true'
      cleanupState[`noListenerAck_server_${id}_errMsg`] = err?.message ?? 'unknown'
    }
  })

  return { channel: ch.client, channelId: id }
}

/**
 * Client sends with ack but server has no listener.
 * The server should respond with an error, rejecting the client's send.
 */
async function onChannelNoListenerAckClient() {
  const ch = new Channel<(msg: string) => string, never>()
  // No ch.listen() — intentionally missing
  return { channel: ch.client }
}

/** Shield validates client-sent data. Typed as `(msg: string) => number`:
 *  - No-ack: valid string arrives, invalid is silently dropped server-side (no client error).
 *  - With-ack: valid returns the length; invalid rejects the client's send with a shield error. */
async function onChannelShieldClient() {
  const ch = new Channel<(msg: string) => number>()
  const received: string[] = []
  ch.listen((msg) => {
    received.push(msg)
    return msg.length
  })
  return { channel: ch.client, getReceived: async () => received }
}

/** Shield validates the client's ack response when the server sends with `{ ack: true }`.
 *  Typed as server→client `(msg: number) => string`:
 *  - Client listener returns string → server's send resolves with the string.
 *  - Client listener returns a non-string → server's send rejects with a shield error. */
async function onChannelShieldServerAck() {
  const ch = new Channel<never, (msg: number) => string>({ ack: true })
  let outcome: { ok: boolean; value?: string; error?: string } | null = null
  return {
    channel: ch.client,
    trigger: async () => {
      try {
        const ack = await ch.send(100, { ack: true })
        outcome = { ok: true, value: ack }
      } catch (err: any) {
        outcome = { ok: false, error: err?.message ?? 'unknown' }
      }
    },
    getOutcome: async (): Promise<{ ok: boolean; value?: string; error?: string } | null> => outcome,
  }
}

const WIRE_LIMIT_BYTES = 64 * 1024 * 1024

function settle(promise: Promise<unknown>): Promise<string> {
  return promise.then(
    (value) => `ok:${String(value)}`,
    (err: any) => `error:${err?.message}`,
  )
}

/** Each end listens twice, and its first listener stops listening on its first message. */
async function onChannelSelfRemovingListener() {
  const ch = new Channel<(msg: string) => void, (msg: string) => void>()
  const serverSeen: string[] = []
  const unlisten = ch.listen((msg) => {
    serverSeen.push(`once:${msg}`)
    unlisten()
  })
  ch.listen((msg) => {
    serverSeen.push(`other:${msg}`)
  })
  ch.onOpen(async () => {
    await ch.send('one')
    await ch.send('two')
  })
  return { channel: ch.client, getServerSeen: async () => serverSeen }
}

/** The server adds what the page sends on it to `sendOrder_<id>`, in the order it gets it: a page opens several. */
async function onChannelSendOrder(id: string) {
  const ch = new Channel<(msg: string) => void, never>()
  const key = `sendOrder_${id}`
  ch.listen((msg) => {
    cleanupState[key] = cleanupState[key] ? `${cleanupState[key]} ${msg}` : msg
  })
  return ch.client
}

/** Each end answers 'cyclic' with an object that can't be serialized. */
async function onChannelUnserializableAnswer() {
  const ch = new Channel<(msg: string) => unknown, (msg: string) => unknown>()
  const id = ch.id
  ch.listen((msg) => {
    if (msg !== 'cyclic') return `ack:${msg}`
    const cyclic: { self?: unknown } = {}
    cyclic.self = cyclic
    return cyclic
  })
  ch.onOpen(async () => {
    cleanupState[`unserializable_${id}_serverSend`] = await settle(ch.send('cyclic', { ack: true }))
    cleanupState[`unserializable_${id}_serverFollowUp`] = await settle(ch.send('ok', { ack: true }))
  })
  return { channel: ch.client, channelId: id }
}

/** The server asks for an answer the page makes larger than the server takes; the page publishes as large on `broadcast`. */
async function onChannelOversize() {
  const ch = new Channel<(msg: string) => string, (msg: string) => string>()
  const id = ch.id
  ch.listen((msg) => `ack:${msg}`)
  ch.onOpen(async () => {
    cleanupState[`oversize_${id}_serverSend`] = await settle(ch.send('big', { ack: true }))
    cleanupState[`oversize_${id}_serverFollowUp`] = await settle(ch.send('ok', { ack: true }))
  })
  return {
    channel: ch.client,
    channelId: id,
    limit: WIRE_LIMIT_BYTES,
    broadcast: new BroadcastChannel({ key: `oversize:${crypto.randomUUID()}` }),
  }
}

/** Sends binary before the page attaches, reusing each buffer for the next send. */
async function onChannelHeldBinary() {
  const ch = new Channel()
  const bytes = new Uint8Array(3)
  const buffer = Buffer.alloc(3)
  const sends: Array<[Uint8Array, number, boolean]> = [
    [bytes, 1, false],
    [bytes, 2, true],
    [buffer, 3, false],
    [buffer, 4, true],
  ]
  for (const [data, value, ack] of sends) {
    data.fill(value)
    void (ack ? ch.sendBinary(data, { ack: true }) : ch.sendBinary(data))
  }
  bytes.fill(9)
  buffer.fill(9)
  return { channel: ch.client }
}

/** Sends 100,000 empty messages of each kind to an unattached channel; counts rejections by error. */
async function onChannelUnattachedFlood() {
  const rejected: Record<'text' | 'binary', Record<string, number>> = { text: {}, binary: {} }
  for (const kind of ['text', 'binary'] as const) {
    const ch = new Channel<never, string>()
    const counts: Record<string, number> = {}
    for (let i = 0; i < 100_000; i++) {
      const send = kind === 'text' ? ch.send('') : ch.sendBinary(new Uint8Array(0))
      send.catch((err: Error) => {
        counts[err.name] = (counts[err.name] ?? 0) + 1
      })
    }
    await new Promise((resolve) => setImmediate(resolve))
    rejected[kind] = { ...counts }
    ch.abort()
  }
  return rejected
}

/** A channel, a broadcast and a generator, each for the page to end. */
async function onChannelEndedValues() {
  async function* numbers() {
    yield 1
    yield 2
  }
  return {
    channel: new Channel().client,
    broadcast: new BroadcastChannel({ key: `ended-values:${crypto.randomUUID()}` }),
    generator: numbers(),
  }
}

/** Sends the page as many bytes as its message asks for. */
async function onChannelSlowLink() {
  const ch = new Channel<(bytes: number) => Promise<void>, never>()
  ch.listen(async (bytes) => {
    await ch.sendBinary(new Uint8Array(bytes))
  })
  return { channel: ch.client }
}

/**
 * At the page's message, sends that many 1 MiB messages, each with its index in its first 4 bytes, in one loop:
 * awaiting each, or not.
 * cleanupState keys:
 *   binaryBurst_<id> = why the first refused send was refused, if one was
 * Then sends `end`, once one fits.
 */
async function onChannelBinaryBurst() {
  const ch = new Channel<(run: { count: number; awaited: boolean }) => void, string>()
  const refused = (err: Error) => {
    cleanupState[`binaryBurst_${ch.id}`] ??= err.message
  }
  ch.listen(async ({ count, awaited }) => {
    for (let i = 0; i < count; i++) {
      const message = new Uint8Array(1024 * 1024)
      new DataView(message.buffer).setUint32(0, i)
      if (awaited) await ch.sendBinary(message).catch(refused)
      else void ch.sendBinary(message).catch(refused)
    }
    while (!ch.isClosed && !(await sendFitted(ch, 'end'))) await new Promise((resolve) => setTimeout(resolve, 100))
  })
  return { channel: ch.client, channelId: ch.id }
}

async function sendFitted<ClientToServer>(ch: Channel<ClientToServer, string>, message: string): Promise<boolean> {
  try {
    await ch.send(message)
    return true
  } catch {
    return false
  }
}

/**
 * At the page's message, sends `burst` 1 MiB messages at once, then a message of `tick` bytes every `everyMs` ms,
 * `ticks` times, none of them awaited, until one is refused.
 * cleanupState keys:
 *   paced_<id> = why that send was refused, or `done`
 */
async function onChannelPaced() {
  const ch = new Channel<(run: { burst: number; tick: number; everyMs: number; ticks: number }) => void, never>()
  ch.listen(async ({ burst, tick, everyMs, ticks }) => {
    let refusal: string | undefined
    const refused = (err: Error) => {
      refusal ??= err.message
    }
    for (let i = 0; i < burst; i++) void ch.sendBinary(new Uint8Array(1024 * 1024)).catch(refused)
    for (let i = 0; i < ticks && refusal === undefined; i++) {
      await new Promise((resolve) => setTimeout(resolve, everyMs))
      void ch.sendBinary(new Uint8Array(tick)).catch(refused)
    }
    cleanupState[`paced_${ch.id}`] = refusal ?? 'done'
  })
  return { channel: ch.client, channelId: ch.id }
}

/**
 * At the page's message, sends that many text messages, each starting with its index, in one loop: of 16 KiB, without
 * awaiting them or awaiting each, or of 64 KiB with `{ ack: true }`, awaiting the acks together.
 * cleanupState keys:
 *   textBurst_<id>_error = why the first refused send was refused, if one was
 *   textBurst_<id>_acked = how many of the ack-requesting sends resolved
 * After the acks settle, sends `end`.
 */
async function onChannelTextBurst() {
  const ch = new Channel<(run: { count: number; mode: 'unawaited' | 'awaited' | 'acks' }) => void, string>()
  const id = ch.id
  ch.listen(async ({ count, mode }) => {
    const sends: Promise<unknown>[] = []
    for (let i = 0; i < count; i++) {
      const message = String(i).padEnd(mode === 'acks' ? 64 * 1024 : 16 * 1024)
      if (mode === 'acks') sends.push(ch.send(message, { ack: true }))
      else if (mode === 'awaited') await ch.send(message)
      else void ch.send(message)
    }
    if (mode !== 'acks') return
    const results = await Promise.allSettled(sends)
    const firstRefused = results.find((r) => r.status === 'rejected')
    if (firstRefused) cleanupState[`textBurst_${id}_error`] = firstRefused.reason.message
    cleanupState[`textBurst_${id}_acked`] = String(results.filter((r) => r.status === 'fulfilled').length)
    void ch.send('end')
  })
  return { channel: ch.client, channelId: id }
}

/** As it opens, sends 2,000 small messages without awaiting them. */
async function onChannelOpenBurst() {
  const ch = new Channel<never, number>()
  ch.onOpen(() => {
    for (let seq = 0; seq < 2000; seq++) void ch.send(seq).catch(() => {})
  })
  return { channel: ch.client }
}

/** At the page's message, sends that many small messages without awaiting them. */
async function onChannelSmallPush() {
  const ch = new Channel<(count: number) => Promise<void>, (seq: number) => void>()
  ch.listen(async (count) => {
    for (let seq = 0; seq < count; seq++) void ch.send(seq)
  })
  return { channel: ch.client }
}

/** At the page's message, adds that many listeners and removes them, and answers with the milliseconds it took. */
async function onChannelManyListeners() {
  const ch = new Channel<(count: number) => number, never>()
  ch.listen((count) => {
    const start = performance.now()
    const removes = Array.from({ length: count }, () => ch.listen(() => 0))
    for (const remove of removes) remove()
    return Math.round(performance.now() - start)
  })
  return { channel: ch.client }
}

/** A download channel that sends the bytes the page asks for, awaiting each 64 KiB, and a channel that answers pings. */
async function onChannelLinkShare() {
  const download = new Channel<(bytes: number) => void, never>()
  download.listen(async (bytes) => {
    for (let sent = 0; sent < bytes && !download.isClosed; sent += 64 * 1024)
      await download.sendBinary(new Uint8Array(64 * 1024))
  })
  const ping = new Channel<(msg: string) => string, never>()
  ping.listen(() => 'pong')
  return { download: download.client, ping: ping.client }
}

/** A broadcast that publishes `count` bodies of `bytes`, closes or aborts, as a channel beside it asks, and answers its
 *  pings.
 *  After `'away'`, the page's next publish drops its connections: one body follows on the cut wire, ahead of that
 *  publish's receipt, and 16 more while the page is away (the card has it wait its whole first delay, 500 ms). `'last'` answers the ordinal of the
 *  newest `<ordinal>:…` text its server subscription got. `'past memory'` publishes three bodies, then one of 3 MiB. */
async function onChannelPublishesBehind(
  bytes = 4 * 1024 * 1024,
  lossy?: boolean,
  key = `behind:${crypto.randomUUID()}`,
) {
  const broadcast = new BroadcastChannel({ key, lossy })
  const publish = (count: number) => {
    for (let i = 0; i < count; i++) void broadcast.publishBinary(new Uint8Array(bytes))
  }
  let lastOrdinal = 'none'
  broadcast.subscribe((message) => {
    if (typeof message === 'string' && /^\d+:/.test(message)) lastOrdinal = message.slice(0, message.indexOf(':'))
  })
  const control = new Channel<
    (msg: 'ping' | 'close' | 'abort' | 'away' | 'cut' | 'last' | 'past memory' | number) => string,
    never
  >()
  control.listen(async (msg) => {
    if (msg === 'ping') return 'pong'
    if (msg === 'last') return lastOrdinal
    if (msg === 'cut') {
      setTimeout(cutWireSockets, 50)
      return 'cut'
    }
    if (msg === 'close') return (await broadcast.close({ timeout: 20_000 }))?.name ?? 'clean'
    if (msg === 'abort') {
      // In the same turn, so the abort comes while all but the first still wait for the wire.
      publish(3)
      broadcast.abort()
      return 'aborted'
    }
    if (msg === 'past memory') {
      // In the same turn, so the three still wait for the wire where a server with a `maxMemory` under 3 MiB can't hold
      // the fourth.
      publish(3)
      void broadcast.publishBinary(new Uint8Array(3 * 1024 * 1024))
      return 'published'
    }
    if (msg === 'away') {
      const stop = broadcast.subscribe(() => {
        stop()
        cutWireSockets()
        publish(1)
        setTimeout(() => publish(16), 100)
      })
      return 'armed'
    }
    publish(msg)
    return 'published'
  })
  return { broadcast, control: control.client }
}

/** Once the page asks, `count` publishes of `bytes` to a lossy broadcast, `periodMs` apart, each with its ordinal and when
 *  it went; then, with `close`, a graceful close. */
async function onChannelLossyTicker(bytes: number, count: number, periodMs: number, close = false) {
  const broadcast = new BroadcastChannel<string>({ key: `ticker:${crypto.randomUUID()}`, lossy: true })
  const publishAll = async () => {
    for (let i = 0; i < count; i++) {
      void broadcast.publish(`${i}:${Date.now()}:`.padEnd(bytes, 'x'))
      await new Promise((resolve) => setTimeout(resolve, periodMs))
    }
    if (close) await broadcast.close({ timeout: 10_000 })
  }
  const control = new Channel<(msg: 'start') => string, never>()
  control.listen(() => {
    void publishAll()
    return 'started'
  })
  return { broadcast, control: control.client }
}

/** A channel's lossy sends. Before it returns, three, a plain one and one more: the page gets the third, the plain one and
 *  the last. Then, once the page asks, `count` more, 1000 / 30 ms apart, each its ordinal, then a plain `'done'`. */
async function onChannelLossySends(count: number) {
  const channel = new Channel<never, string>()
  for (const value of ['L1', 'L2', 'L3']) void channel.send(value, { lossy: true })
  void channel.send('R1')
  void channel.send('L4', { lossy: true })
  const sendAll = async () => {
    for (let i = 0; i < count; i++) {
      void channel.send(String(i), { lossy: true })
      await new Promise((resolve) => setTimeout(resolve, 1000 / 30))
    }
    void channel.send('done')
  }
  const control = new Channel<(msg: 'start') => string, never>()
  control.listen(() => {
    void sendAll()
    return 'started'
  })
  return { channel: channel.client, control: control.client }
}

/** A channel the page sends on, some sends lossy: what the server reads, in order, as JSON in `cleanupState`. */
async function onChannelLossyFromPage() {
  const channel = new Channel<string, never>()
  const key = `lossyFromPage_${channel.id}`
  const read: string[] = []
  cleanupState[key] = '[]'
  channel.listen((value) => {
    read.push(value)
    cleanupState[key] = JSON.stringify(read)
  })
  return { channel: channel.client, channelId: channel.id }
}

/** Eight channels with 1 MiB queued on each before the telefunction returns. An acknowledged send to one answers how its
 *  queued send went. */
async function onChannelsQueuedBeforeReturn() {
  return Array.from({ length: 8 }, () => {
    const channel = new Channel<(msg: 'how') => string, never>()
    const queuedOutcome = async () => {
      try {
        await channel.sendBinary(new Uint8Array(1024 * 1024))
        return 'delivered'
      } catch (err) {
        return err instanceof Error ? err.name : String(err)
      }
    }
    const queued = queuedOutcome()
    channel.listen(() => queued)
    return channel.client
  })
}

/** A channel whose `{ ack: true }` sends wait for a release, then each answers 4 KiB, and one beside it. `'started'`
 *  answers how many wait; `'release'` drops the page's connections and answers them while the page is away. A send
 *  of `'next'` is answered at once. */
async function onChannelAcksWaiting() {
  let release = () => {}
  const released = new Promise<void>((resolve) => (release = resolve))
  let started = 0
  const channel = new Channel<(msg: number | 'next') => string, never>()
  channel.listen(async (msg) => {
    if (msg === 'next') return 'answered next'
    started++
    await released
    return 'x'.repeat(4096)
  })
  const control = new Channel<(msg: 'started' | 'release') => string, never>()
  control.listen((msg) => {
    if (msg === 'started') return String(started)
    cutWireSockets()
    setTimeout(release, 100)
    return 'released'
  })
  return { channel: channel.client, control: control.client }
}

/** A broadcast, and a channel that shows the page's upgrade finished: what the page sends waits for that. */
async function onChannelAcrossFlip() {
  const key = `across-flip:${crypto.randomUUID()}`
  const broadcast = new BroadcastChannel<string>({ key })
  const control = new Channel<(msg: string) => void, never>()
  control.listen(() => {})
  return { key, broadcast, control: control.client }
}

async function onPublishAcrossFlip(key: string, bytes: number) {
  await Broadcast.publish(key, 'x'.repeat(bytes))
}

/** An upload channel that answers with the bytes it received, and a channel that ticks every 100 ms until the page closes it. */
async function onChannelSlowUplink() {
  const upload = new Channel<(msg: 'received') => number, never>()
  let received = 0
  upload.listenBinary((data) => {
    received += data.byteLength
  })
  upload.listen(() => received)
  const ticks = new Channel<never, (tick: number) => void>()
  let tick = 0
  const timer = setInterval(() => {
    if (ticks.isClosed) return clearInterval(timer)
    void ticks.send(tick++).catch(() => {})
  }, 100)
  return { upload: upload.client, ticks: ticks.client }
}

/** A channel that answers. */
async function onChannelOpenAnswer() {
  const ch = new Channel<(msg: string) => string, never>()
  ch.listen(() => 'answer')
  return { channel: ch.client }
}

async function onChannelOpenHello() {
  const ch = new Channel<never, string>()
  ch.onOpen(() => void ch.send('hello').catch(() => {}))
  return { channel: ch.client }
}

/** Registers an onOpen once the channel opened and an onClose once it closed: each runs at once, the onClose with what
 *  the channel ended with. */
async function onChannelLateCallbacks() {
  const ch = new Channel<never, string>()
  const id = ch.id
  ch.onOpen(() => {
    setTimeout(() => {
      let ranAtOnce = false
      ch.onOpen(() => {
        ranAtOnce = true
      })
      cleanupState[`late_${id}_onOpen`] = String(ranAtOnce)
      void ch.send('opened').catch(() => {})
    })
  })
  ch.onClose(() => {
    setTimeout(() => {
      let closeErr = 'not run'
      ch.onClose((err) => {
        closeErr = formatCloseError(err as CloseError)
      })
      cleanupState[`late_${id}_onClose`] = closeErr
    })
  })
  return { channel: ch.client, channelId: id }
}

/** Its first onOpen throws an Abort: the channel aborts with that value, and the onOpen after it doesn't run. */
async function onChannelOpenAbort() {
  const ch = new Channel<never, never>()
  const id = ch.id
  cleanupState[`openAbort_${id}_second`] = 'not run'
  ch.onOpen(() => {
    throw Abort('stop')
  })
  ch.onOpen(() => {
    cleanupState[`openAbort_${id}_second`] = 'run'
  })
  return { channel: ch.client, channelId: id }
}

async function onChannelApiProbe() {
  const ch = new Channel<string, string>()
  ch.onOpen(async () => {
    await ch.opened
    for await (const message of ch.messages()) {
      if (message.type === 'text') await ch.send(message.data)
      else await ch.sendBinary(message.data)
    }
  })
  return { channel: ch.client }
}

async function onChannelAckOwnership() {
  const ch = new Channel<string, string>()
  ch.listen(() => 'answer')
  ch.listen((data) => (data === 'conflict' ? 'other' : undefined))
  return { channel: ch.client }
}

/** What each assignment `config.channel` refuses says, now that a channel ran; `null` for one it accepts. */
async function onChannelConfigChecks() {
  new Channel<never, never>().abort()
  const assign = (channel: object) => {
    try {
      config.channel = { pingInterval: 1000, ...channel }
      return null
    } catch (err) {
      return err instanceof Error ? err.message : String(err)
    }
  }
  return {
    same: assign({}),
    changed: assign({ reconnectTimeout: 61_000 }),
    reconnectTimeout: assign({ reconnectTimeout: 999 }),
    pingInterval: assign({ pingInterval: 999 }),
    maxMemory: assign({ maxMemory: 2 * 1024 * 1024 - 1 }),
    removed: assign({ bufferLimit: 1 }),
  }
}

async function onChannelBudgets() {
  const bytes = new Channel<never, string>()
  const refused = (err: Error) => {
    cleanupState[`budget_${bytes.id}`] ??= err.message
  }
  const recordCredit = async () => {
    await bytes.send('x'.repeat(4 * 1024))
    cleanupState[`budget_${bytes.id}_credit`] = 'accepted'
  }
  bytes.onOpen(() => {
    void recordCredit()
    for (let i = 0; i < 6000; i++) void bytes.send('x'.repeat(1024)).catch(refused)
  })
  return { bytes: bytes.client }
}

/**
 * With a `maxMemory` of 2 MiB, awaits a send of 1 KiB before the page attaches, one of 5 MiB, and one of 1 KiB.
 * cleanupState: awaitedFromOffline_<id> = for each send, `sent` or why it was refused
 */
async function onChannelAwaitedFromOffline() {
  const ch = new Channel<never, string>()
  const sendAll = async () => {
    const sends: string[] = []
    for (const bytes of [1024, 5 * 1024 * 1024, 1024]) {
      try {
        await ch.sendBinary(new Uint8Array(bytes))
        sends.push('sent')
      } catch (err) {
        sends.push(err instanceof Error ? err.message : String(err))
      }
    }
    cleanupState[`awaitedFromOffline_${ch.id}`] = JSON.stringify(sends)
  }
  void sendAll()
  return { channel: ch.client, channelId: ch.id }
}

// A channel's limit, 2 MiB less the eighth kept for sends waiting for room, is these 1,834,487 UTF-8 bytes, the two
// quotes around them, a frame's 7 bytes and a held send's 512.
const atLimitTexts = {
  twoBytes: `${'é'.repeat(917_243)}x`,
  threeBytes: `${'€'.repeat(611_495)}xx`,
  fourBytes: `${'😀'.repeat(458_621)}xxx`,
}

/** A channel sending, as its first send, the text of `kind` that fits its limit to the byte, or one byte more. Told, it
 *  closes: `maxMemory` is the server's, and the next channel needs all it may hold.
 *  cleanupState: atLimit_<kind>_<fits|over> = `accepted`, or why the send was refused. */
async function onChannelAtLimit(kind: keyof typeof atLimitTexts, over: boolean) {
  const ch = new Channel<never, string>()
  const name = `atLimit_${kind}_${over ? 'over' : 'fits'}`
  ch.onOpen(async () => {
    cleanupState[name] = 'accepted'
    try {
      await ch.send(over ? `${atLimitTexts[kind]}x` : atLimitTexts[kind], { ack: true })
    } catch (err) {
      // The page has no listener to answer the send that went.
      if (err instanceof Error && err.name === 'ChannelOverflowError') cleanupState[name] = err.message
    }
    ch.close()
  })
  return { channel: ch.client }
}

/** cleanupState: ownBytes_<alone|beside> = how many frames from the page weren't its listeners' own. */
async function onChannelOwnBytes() {
  const alone = new Channel<never, never>()
  const beside = new Channel<never, never>()
  listenOwnBytesAlone(alone, (notOwn) => void (cleanupState.ownBytes_alone = String(notOwn)))
  listenOwnBytesBeside(beside, (notOwn) => void (cleanupState.ownBytes_beside = String(notOwn)))
  for (const ch of [alone, beside]) ch.onOpen(() => void sendOwnBytes(ch))
  return { alone: alone.client, beside: beside.client }
}

/** Three acknowledged sends of 800 KiB before the page attaches, and an answer to each of the page's own. */
async function onChannelOfflineBudgets() {
  const ch = new Channel<(msg: string) => string, string>()
  ch.listen((msg) => `answered ${msg}`)
  // Sent before the page attaches: they wait in the channel's buffer until it does.
  const sends = Array.from({ length: 3 }, () => ch.send('x'.repeat(800 * 1024), { ack: true }))
  const recordOutcomes = async () => {
    const results = await Promise.allSettled(sends)
    cleanupState[`offline_budget_${ch.id}`] = JSON.stringify(
      results.map((r) => (r.status === 'rejected' ? `${r.reason.name}: ${r.reason.message}` : 'answered')),
    )
  }
  void recordOutcomes()
  return { channel: ch.client }
}

async function onChannelCreditFailure() {
  const ch = new Channel<string, string>()
  ch.listen(() => new Promise<void>(() => {}))
  ch.onOpen(() => {
    const sends = Array.from({ length: 300 }, () => ch.send('x'))
    ch.abort('capacity-failure')
    void Promise.allSettled(sends).then((results) => {
      cleanupState[`credit_${ch.id}`] = String(results.every((r) => r.status === 'fulfilled'))
    })
  })
  return { channel: ch.client }
}

async function onChannelLateOpenAbort() {
  const ch = new Channel<never, never>()
  ch.onOpen(() => {
    setTimeout(() =>
      ch.onOpen(() => {
        throw Abort('late-stop')
      }),
    )
  })
  return { channel: ch.client }
}

async function onChannelIteratorAck() {
  const channel = new Channel<string, string>()
  let receiver: ReturnType<typeof prepareIteratorAck>
  return {
    channel: channel.client,
    prepare: (options: IteratorAckOptions) => {
      receiver = prepareIteratorAck(channel, options)
    },
    primed: () => receiver.primed(),
    cancel: () => receiver.cancel(),
    answers: () => receiver.answers(),
    send: (options: { binary: boolean; prime: boolean }) => sendIteratorAck(channel, options),
  }
}
