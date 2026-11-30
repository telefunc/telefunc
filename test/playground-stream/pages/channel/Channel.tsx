export { ChannelDemo }

import { prepareIteratorAck, sendIteratorAck, type IteratorAckOptions } from './iteratorAckProbe'
import { sendOwnBytes, listenOwnBytesAlone, listenOwnBytesBeside } from './ownBytesProbe'
import { openChannel } from './openChannel'
import {
  PublishesBehind,
  BroadcastOverflow,
  BroadcastBehind,
  LossyKeepsUp,
  LossyTicker,
  BroadcastBehindCloses,
  BroadcastAwayShared,
  initialBroadcastBackpressureState,
  type BroadcastBackpressureState,
} from './BroadcastBackpressure'
import { LossySends, LossyFromPage, initialLossySendsState, type LossySendsState } from './LossySends'
import { ChannelsQueued, AcksWaiting, initialSendsPastMemoryState, type SendsPastMemoryState } from './SendsPastMemory'

import React, { useCallback, useEffect, useRef, useState } from 'react'
import { Abort as TelefuncAbort, abort, ChannelOverflowError, close, withContext } from 'telefunc/client'
import {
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
  onChannelUplinkOrder,
  onChannelAcrossFlip,
  onPublishAcrossFlip,
  onChannelOpenAnswer,
  onChannelOpenHello,
  onChannelConfigChecks,
  onChannelBudgets,
  onChannelAwaitedFromOffline,
  onChannelAtLimit,
  onChannelOwnBytes,
  onChannelOfflineBudgets,
  onChannelCreditFailure,
  onChannelAckOwnership,
  onChannelApiProbe,
  onChannelIteratorAck,
  onChannelLateCallbacks,
  onChannelOpenAbort,
  onChannelLateOpenAbort,
} from './Channel.telefunc'

declare global {
  interface Window {
    /** The across-flip row's publish of `bytes`, and its send once the page took the new wire. */
    publishAcrossFlip?: (bytes: number) => Promise<unknown>
    sendAcrossFlip?: () => Promise<unknown>
    /** Lets the send-order row go on. */
    sendOrderGo?: (value: unknown) => void
    /** Opens a channel the server keeps open (`onChannelPerSendAck`): 'opened', or the message it ended with. */
    openAckChannel?: () => Promise<string>
    /** Opens a channel the server aborts with a reason it can't send (`onChannelAbortUnsendable`), and how it ended. */
    abortWithUnsendable?: (
      reason: 'circular' | 'oversize',
      beforeOpen: boolean,
    ) => Promise<{ id: string; isAbort: boolean; abortValue: unknown }>
    /** Opens a channel the server counts the messages of (`onChannelCounted`), over `transports` when given, as `name`,
     *  on the connection of `connectionKey`, else on one of its own: its id once it opened, or the message it ended with. */
    openCounted?: (
      transports?: ('sse' | 'ws')[],
      slot?: { name?: string; connectionKey?: string },
    ) => Promise<{ id: string } | { ended: string }>
    /** Sends `msg` on the channel `openCounted()` opened as `name`: its answer, or the message the send failed with. */
    sendCounted?: (msg: string, name?: string) => Promise<string>
    /** How the channel `openCounted()` opened as `name` ended: the message it ended with. */
    countedEnd?: (name?: string) => Promise<string>
  }
}

// ── Types ────────────────────────────────────────────────────────────────────

type LogEntry = {
  id: number
  direction: 'in' | 'out' | 'system'
  text: string
  time: string
}

type ChannelState = {
  connected: boolean
  onOpenFired: boolean
  mainChannelOnCloseFiredClean: boolean | null
  tickCount: number
  /** Server-side count field from the most recent tick message. */
  lastTickServerCount: number | null
  /** True if any tick arrived with count <= the previous tick's count (detects dups/replay). */
  tickWentBackward: boolean
  pingAck: string | null
  welcomeReceived: boolean
  lastEchoText: string | null
  lastEchoAck: string | null
  isClosedAfterClose: boolean | null
  serverAbortReceived: { isAbort: boolean; abortValue: unknown } | null
  clientAbortClosed: boolean | null
  noAckSendVoid: boolean | null
  perSendAck: string | null
  hookServerMessages: string[]
  hookClientOnCloseClean: boolean | null
  hookChannelId: string | null
  binaryRoundTripOk: boolean | null
  binaryByteCount: number | null
  multiCh1LastVal: number | null
  multiCh2LastVal: number | null
  /** ch1 values are strictly +1 each time (proves correct demux, no skips, no repeats). */
  multiCh1IsMonotonic: boolean | null
  /** ch2 values are strictly +100 each time. */
  multiCh2IsMonotonic: boolean | null
  clientAbortServerChannelId: string | null
  clientAbortServerOnOpenFired: boolean | null
  earlyCloseChannelId: string | null
  ackListenerAbortErr: { isAbort: boolean; abortValue: unknown } | null
  heldBytes: number | null
  lateAnswerAsked: boolean
  listenerAborted: boolean
  ackListenerBugErr: string | null
  ackListenerBugRecoveryAck: string | null
  clientAckListenerBugChannelId: string | null
  serverPendingAckAbortChannelId: string | null
  abortThenSendChannelId: string | null
  pendingAckAbortChannelId: string | null
  clientAbortThenSendErr: string | null
  clientPendingAckCloseErr: string | null
  peerShorterCloseChannelId: string | null
  longerCloseAfterPeerMs: number | null
  clientPendingAckCloseReconnectChannelId: string | null
  clientPendingAckCloseReconnectOnOpenFired: boolean | null
  clientPendingAckCloseReconnectErr: string | null
  serverPendingAckCloseReconnectChannelId: string | null
  serverPendingAckCloseReconnectOnOpenFired: boolean | null
  serverPendingAckCloseReconnectClientOnCloseClean: boolean | null
  /** Channel ID for the upstream reconnect test channel. */
  upstreamReconnectChannelId: string | null
  noListenerAckServerChannelId: string | null
  noListenerAckServerErr: string | null
  noListenerAckClientErr: string | null
  /** A1: client.send(valid) without ack — server receives. */
  shieldClientSendNoAckReceived: string[] | null
  /** A2: client.send(invalid) without ack — silently dropped; client send didn't throw. */
  shieldClientSendNoAckInvalidReceived: string[] | null
  shieldClientSendNoAckInvalidThrew: boolean | null
  /** B1: client.send(valid, {ack:true}) → ack (number = string length). */
  shieldClientSendAckValid: number | null
  /** B2: client.send(invalid, {ack:true}) → rejects with shield error. */
  shieldClientSendAckInvalidError: string | null
  /** C1: server.send(valid, {ack:true}), client listener returns valid string → resolves. */
  shieldServerAckValid: { ok: boolean; value?: string; error?: string } | null
  /** C2: server.send(valid, {ack:true}), client listener returns invalid → rejects. */
  shieldServerAckInvalid: { ok: boolean; value?: string; error?: string } | null
  selfRemovingListener: { pageSeen: string[]; serverSeen: string[] } | null
  sendOrder: { id: string; sent: boolean } | null
  unserializableAnswer: { channelId: string; pageSend: string; pageFollowUp: string; isClosed: boolean } | null
  leftOpen: boolean
  oversize: {
    channelId: string
    thrown: string[]
    followUp: string
    isClosed: boolean
    broadcastIsClosed: boolean
  } | null
  heldBinary: number[][] | null
  unattachedFlood: Record<'text' | 'binary', Record<string, number>> | null
  durationLimits: { withContext: string; close: string; ack: string } | null
  endedValuesReady: boolean
  endedValuesCollected: boolean[] | null
  slowLinkReceived: number | null
  binaryBurst: { channelId: string; received: number; inOrder: boolean; closeErr: string | null } | null
  paced: { channelId: string; receivedBytes: number; closeErr: string | null; ended: boolean } | null
  textBurst: { channelId: string; received: number; inOrder: boolean; closeErr: string | null } | null
  awaitedFromOffline: { channelId: string; received: number; closeErr: string | null } | null
  openBurstReceived: number | null
  freshBinaryEchoed: number | null
  helloBesideBurst: boolean
  smallPushReceived: number[] | null
  manyListenersMs: { page: number; server: number | null } | null
  linkShare: { pingMs: number[]; downloaded: number } | null
  slowUplink: { uploaded: number; opened: string; longestTickGapMs: number } | null
  acrossFlip: { received: number[] } | null
  lateCallbacks: { channelId: string; onOpen: boolean; onCloseAbortValue: unknown } | null
  openAbort: { channelId: string; abortValue: unknown } | null
} & BroadcastBackpressureState &
  LossySendsState &
  SendsPastMemoryState

const initialState: ChannelState = {
  connected: false,
  onOpenFired: false,
  mainChannelOnCloseFiredClean: null,
  tickCount: 0,
  lastTickServerCount: null,
  tickWentBackward: false,
  pingAck: null,
  welcomeReceived: false,
  lastEchoText: null,
  lastEchoAck: null,
  isClosedAfterClose: null,
  serverAbortReceived: null,
  clientAbortClosed: null,
  noAckSendVoid: null,
  perSendAck: null,
  hookServerMessages: [],
  hookClientOnCloseClean: null,
  hookChannelId: null,
  binaryRoundTripOk: null,
  binaryByteCount: null,
  multiCh1LastVal: null,
  multiCh2LastVal: null,
  multiCh1IsMonotonic: null,
  multiCh2IsMonotonic: null,
  clientAbortServerChannelId: null,
  clientAbortServerOnOpenFired: null,
  earlyCloseChannelId: null,
  ackListenerAbortErr: null,
  heldBytes: null,
  lateAnswerAsked: false,
  listenerAborted: false,
  ackListenerBugErr: null,
  ackListenerBugRecoveryAck: null,
  clientAckListenerBugChannelId: null,
  serverPendingAckAbortChannelId: null,
  abortThenSendChannelId: null,
  pendingAckAbortChannelId: null,
  clientAbortThenSendErr: null,
  clientPendingAckCloseErr: null,
  peerShorterCloseChannelId: null,
  longerCloseAfterPeerMs: null,
  clientPendingAckCloseReconnectChannelId: null,
  clientPendingAckCloseReconnectOnOpenFired: null,
  clientPendingAckCloseReconnectErr: null,
  serverPendingAckCloseReconnectChannelId: null,
  serverPendingAckCloseReconnectOnOpenFired: null,
  serverPendingAckCloseReconnectClientOnCloseClean: null,
  upstreamReconnectChannelId: null,
  noListenerAckServerChannelId: null,
  noListenerAckServerErr: null,
  noListenerAckClientErr: null,
  shieldClientSendNoAckReceived: null,
  shieldClientSendNoAckInvalidReceived: null,
  shieldClientSendNoAckInvalidThrew: null,
  shieldClientSendAckValid: null,
  shieldClientSendAckInvalidError: null,
  shieldServerAckValid: null,
  shieldServerAckInvalid: null,
  selfRemovingListener: null,
  sendOrder: null,
  unserializableAnswer: null,
  oversize: null,
  leftOpen: false,
  heldBinary: null,
  unattachedFlood: null,
  durationLimits: null,
  endedValuesReady: false,
  endedValuesCollected: null,
  slowLinkReceived: null,
  binaryBurst: null,
  paced: null,
  textBurst: null,
  awaitedFromOffline: null,
  openBurstReceived: null,
  freshBinaryEchoed: null,
  helloBesideBurst: false,
  smallPushReceived: null,
  manyListenersMs: null,
  linkShare: null,
  slowUplink: null,
  acrossFlip: null,
  lateCallbacks: null,
  openAbort: null,
  ...initialBroadcastBackpressureState,
  ...initialLossySendsState,
  ...initialSendsPastMemoryState,
}

/** One case of a cancelled iterator: `direction` is the side whose iterator is cancelled. */
async function runIteratorAck(iteratorCase: IteratorAckOptions & { direction: 'server' | 'client' }) {
  const { direction, ...options } = iteratorCase
  const { binary } = options
  const remote = await onChannelIteratorAck()
  const { channel } = remote
  if (direction === 'server') await remote.prepare(options)
  const receiver = direction === 'server' ? remote : prepareIteratorAck(channel, options)
  const send = (prime: boolean) =>
    direction === 'client' ? remote.send({ binary, prime }) : sendIteratorAck(channel, { binary, prime })
  if (options.mode === 'return') {
    await send(true)
    await receiver.primed()
  }
  const pending = send(false)
  await receiver.cancel()
  const control = await send(false)
  const result = {
    ...iteratorCase,
    ack: String(await pending),
    control: String(control),
    answers: await receiver.answers(),
    open: !channel.isClosed,
  }
  await channel.close()
  close(remote)
  return result
}

/** Shows `text` in the page's element at `selector`. */
function showResult(selector: string, text: string) {
  const output = document.querySelector(selector)
  if (!output) throw new Error(`Expected ${selector} on the page`)
  output.textContent = text
}

function timestamp() {
  return new Date().toLocaleTimeString('en-US', { hour12: false, fractionalSecondDigits: 3 })
}

// ── Component ────────────────────────────────────────────────────────────────

function ChannelDemo() {
  const [hydrated, setHydrated] = useState(false)
  const [logs, setLogs] = useState<LogEntry[]>([])
  const [connected, setConnected] = useState(false)
  const [disconnecting, setDisconnecting] = useState(false)
  const [echoInput, setEchoInput] = useState('')
  const [channelState, setChannelState] = useState<ChannelState>(initialState)
  // The scenarios in files of their own show their state here too: the e2e tests read all of it from `#channel-state`.
  const showState = useCallback((state: Partial<ChannelState>) => setChannelState((s) => ({ ...s, ...state })), [])

  const idRef = useRef(0)
  const bottomRef = useRef<HTMLDivElement>(null)

  // Channel refs — kept so cleanup on unmount can close them
  const channelRef = useRef<Awaited<ReturnType<typeof onChannelInit>>['channel'] | null>(null)
  const initResultRef = useRef<Awaited<ReturnType<typeof onChannelInit>> | null>(null)
  const abortChannelRef = useRef<Awaited<ReturnType<typeof onChannelAbortTest>>['channel'] | null>(null)
  const perSendChannelRef = useRef<Awaited<ReturnType<typeof onChannelPerSendAck>>['channel'] | null>(null)
  const hookChannelRef = useRef<Awaited<ReturnType<typeof onChannelHookInstrument>>['channel'] | null>(null)
  const binaryChannelRef = useRef<Awaited<ReturnType<typeof onChannelBinary>>['channel'] | null>(null)
  const multiCh1Ref = useRef<Awaited<ReturnType<typeof onChannelMulti>>['channel1'] | null>(null)
  const multiCh2Ref = useRef<Awaited<ReturnType<typeof onChannelMulti>>['channel2'] | null>(null)
  const clientAbortServerChannelRef = useRef<
    Awaited<ReturnType<typeof onChannelClientAbortInstrument>>['channel'] | null
  >(null)
  const ackListenerAbortChannelRef = useRef<Awaited<ReturnType<typeof onChannelAckListenerAbort>>['channel'] | null>(
    null,
  )
  const ackListenerBugChannelRef = useRef<Awaited<ReturnType<typeof onChannelAckListenerBug>>['channel'] | null>(null)
  const clientAckListenerBugChannelRef = useRef<
    Awaited<ReturnType<typeof onChannelClientAckListenerBug>>['channel'] | null
  >(null)
  const serverPendingAckAbortChannelRef = useRef<
    Awaited<ReturnType<typeof onChannelServerPendingAckAbort>>['channel'] | null
  >(null)
  const abortThenSendChannelRef = useRef<Awaited<ReturnType<typeof onChannelAbortThenSend>>['channel'] | null>(null)
  const pendingAckAbortChannelRef = useRef<Awaited<ReturnType<typeof onChannelPendingAckAbort>>['channel'] | null>(null)
  const clientAbortThenSendChannelRef = useRef<
    Awaited<ReturnType<typeof onChannelClientAbortThenSend>>['channel'] | null
  >(null)
  const clientPendingAckCloseChannelRef = useRef<
    Awaited<ReturnType<typeof onChannelClientPendingAckClose>>['channel'] | null
  >(null)
  const clientPendingAckCloseReconnectChannelRef = useRef<
    Awaited<ReturnType<typeof onChannelClientPendingAckCloseReconnect>>['channel'] | null
  >(null)
  const serverPendingAckCloseReconnectChannelRef = useRef<
    Awaited<ReturnType<typeof onChannelServerPendingAckCloseReconnectOpen>>['channel'] | null
  >(null)
  const upstreamReconnectChannelRef = useRef<Awaited<ReturnType<typeof onChannelUpstreamReconnect>>['channel'] | null>(
    null,
  )
  const upstreamReconnectSeqRef = useRef(0)
  const noListenerAckServerChannelRef = useRef<
    Awaited<ReturnType<typeof onChannelNoListenerAckServer>>['channel'] | null
  >(null)
  const endedValuesRef = useRef<WeakRef<object>[]>([])

  useEffect(() => setHydrated(true), [])

  useEffect(() => {
    bottomRef.current?.scrollIntoView({ behavior: 'smooth' })
  }, [logs])

  useEffect(() => {
    return () => {
      channelRef.current?.close()
      abortChannelRef.current?.close()
      perSendChannelRef.current?.close()
      hookChannelRef.current?.close()
      binaryChannelRef.current?.close()
      multiCh1Ref.current?.close()
      multiCh2Ref.current?.close()
      clientAbortServerChannelRef.current?.close()
      ackListenerAbortChannelRef.current?.close()
      ackListenerBugChannelRef.current?.close()
      clientAckListenerBugChannelRef.current?.close()
      serverPendingAckAbortChannelRef.current?.close()
      abortThenSendChannelRef.current?.close()
      pendingAckAbortChannelRef.current?.close()
      clientAbortThenSendChannelRef.current?.close()
      clientPendingAckCloseChannelRef.current?.close()
      clientPendingAckCloseReconnectChannelRef.current?.close()
      serverPendingAckCloseReconnectChannelRef.current?.close()
      upstreamReconnectChannelRef.current?.close()
    }
  }, [])

  const addLog = useCallback((direction: LogEntry['direction'], text: string) => {
    setLogs((prev) => [...prev, { id: ++idRef.current, direction, text, time: timestamp() }])
  }, [])

  // ── Handlers ─────────────────────────────────────────────────────────────

  const connect = useCallback(async () => {
    if (channelRef.current && !channelRef.current.isClosed) return
    addLog('system', 'Calling onChannelInit()...')
    const result = await openChannel(onChannelInit)
    initResultRef.current = result
    const { channel, serverTime } = result
    channelRef.current = channel
    addLog('system', `Connected! Server time: ${new Date(serverTime).toISOString()}`)
    setConnected(true)
    setChannelState((s) => ({ ...s, connected: true }))
    channel.onOpen(() => {
      addLog('system', 'onOpen fired')
      setChannelState((s) => ({ ...s, onOpenFired: true }))
    })
    channel.onClose((err) => {
      addLog('system', `onClose fired — err=${err ? err.message : 'none'}`)
      setChannelState((s) => ({ ...s, mainChannelOnCloseFiredClean: err === null }))
    })
    channel.listen((msg) => {
      addLog('in', JSON.stringify(msg))
      if (msg.type === 'tick')
        setChannelState((s) => ({
          ...s,
          tickCount: s.tickCount + 1,
          lastTickServerCount: msg.count,
          tickWentBackward:
            s.tickWentBackward || (s.lastTickServerCount !== null && msg.count <= s.lastTickServerCount),
        }))
      if (msg.type === 'welcome') setChannelState((s) => ({ ...s, welcomeReceived: true }))
      if (msg.type === 'echo') setChannelState((s) => ({ ...s, lastEchoText: msg.text }))
      return `client-ack:${msg.type}`
    })
    try {
      const ack = await channel.send({ type: 'ping' })
      addLog('out', JSON.stringify({ type: 'ping' }))
      addLog('system', `ack from server: ${JSON.stringify(ack)}`)
      setChannelState((s) => ({ ...s, pingAck: ack as string }))
    } catch (err: any) {
      if (channel.isClosed && err?.name === 'ChannelClosedError') return
      throw err
    }
  }, [addLog])

  const disconnect = useCallback(async () => {
    const channel = channelRef.current
    if (!channel) return
    setDisconnecting(true)
    try {
      await channel.close()
    } finally {
      setDisconnecting(false)
    }
    setChannelState((s) => ({ ...s, connected: false, isClosedAfterClose: channel.isClosed }))
    channelRef.current = null
    setConnected(false)
    addLog('system', 'Disconnected')
  }, [addLog])

  const sendEcho = useCallback(async () => {
    if (channelRef.current?.isClosed !== false || !echoInput.trim()) return
    const msg = { type: 'echo' as const, text: echoInput.trim() }
    setEchoInput('')
    addLog('out', JSON.stringify(msg))
    const ack = await channelRef.current.send(msg)
    addLog('system', `ack from server: ${JSON.stringify(ack)}`)
    setChannelState((s) => ({ ...s, lastEchoAck: ack as string }))
  }, [echoInput, addLog])

  const sendEchoNoAck = useCallback(() => {
    if (channelRef.current?.isClosed !== false) return
    const msg = { type: 'echo' as const, text: 'no-ack-test' }
    addLog('out', `${JSON.stringify(msg)} [no-ack]`)
    const ret = channelRef.current.send(msg, { ack: false })
    ret.then((val) => setChannelState((s) => ({ ...s, noAckSendVoid: val === undefined })))
  }, [addLog])

  const testClientAbort = useCallback(() => {
    const result = initResultRef.current
    const channel = channelRef.current
    if (!result || !channel) {
      addLog('system', 'No active connection to abort')
      return
    }
    channel.onClose((err) =>
      setChannelState((s) => ({ ...s, clientAbortClosed: channel.isClosed && err instanceof TelefuncAbort })),
    )
    addLog('system', 'Calling abort(result)...')
    initResultRef.current = null
    abort(result)
    channelRef.current = null
    setConnected(false)
    addLog('system', 'abort(result) called')
  }, [addLog])

  useEffect(() => {
    window.openAckChannel = async () => {
      const { channel } = await openChannel(onChannelPerSendAck)
      return new Promise<string>((resolve) => {
        channel.onOpen(() => resolve('opened'))
        channel.onClose((err) => resolve(err instanceof Error ? err.message : String(err)))
      })
    }
    const counted = new Map<
      string,
      { channel: { send(msg: string, options: { ack: true }): Promise<string> }; end: Promise<string> }
    >()
    window.openCounted = async (transports, { name = '', connectionKey = crypto.randomUUID() } = {}) => {
      const context = { connectionKey, ...(transports ? { transports } : {}) }
      const { id, channel } = await openChannel(withContext(onChannelCounted, { channel: context }))
      const end = new Promise<string>((resolve) =>
        channel.onClose((err) => resolve(err instanceof Error ? err.message : String(err))),
      )
      counted.set(name, { channel, end })
      return Promise.race([
        new Promise<{ id: string }>((resolve) => channel.onOpen(() => resolve({ id }))),
        end.then((ended) => ({ ended })),
      ])
    }
    window.sendCounted = (msg, name = '') =>
      counted
        .get(name)!
        .channel.send(msg, { ack: true })
        .catch((err: unknown) => (err instanceof Error ? err.message : String(err)))
    window.countedEnd = (name = '') => counted.get(name)!.end
    window.abortWithUnsendable = async (reason, beforeOpen) => {
      const { id, channel } = await openChannel(() => onChannelAbortUnsendable(reason, beforeOpen))
      const err = await new Promise<unknown>((resolve) => channel.onClose(resolve))
      return { id, isAbort: err instanceof TelefuncAbort, abortValue: (err as { abortValue?: unknown }).abortValue }
    }
  }, [])

  const testServerAbort = useCallback(async () => {
    addLog('system', 'Starting server-abort test...')
    const { channel } = await openChannel(onChannelAbortTest)
    abortChannelRef.current = channel
    channel.onClose((err) => {
      const e = err as any
      addLog(
        'system',
        `server-abort onClose: isAbort=${e instanceof TelefuncAbort} abortValue=${JSON.stringify(e?.abortValue)}`,
      )
      setChannelState((s) => ({
        ...s,
        serverAbortReceived: { isAbort: e instanceof TelefuncAbort, abortValue: e?.abortValue ?? null },
      }))
    })
  }, [addLog])

  const testPerSendAck = useCallback(async () => {
    addLog('system', 'Starting per-send ack test...')
    const { channel } = await openChannel(onChannelPerSendAck)
    perSendChannelRef.current = channel
    try {
      const ack = await channel.send('per-send-test', { ack: true })
      addLog('system', `per-send ack: ${JSON.stringify(ack)}`)
      setChannelState((s) => ({ ...s, perSendAck: ack as string }))
    } catch (err) {
      setChannelState((s) => ({ ...s, perSendAck: (err as Error).name }))
    } finally {
      await channel.close()
    }
  }, [addLog])

  const testHookInstrument = useCallback(async () => {
    addLog('system', 'Starting hook instrumentation test...')
    const { channel, channelId } = await openChannel(onChannelHookInstrument)
    hookChannelRef.current = channel
    setChannelState((s) => ({ ...s, hookChannelId: channelId }))
    channel.onClose((err) => {
      addLog('system', `hook-channel onClose fired — err=${err ? err.message : 'none'}`)
      setChannelState((s) => ({ ...s, hookClientOnCloseClean: err === null }))
      hookChannelRef.current = null
    })
    channel.listen((msg) => {
      const key = `${msg.type}:${msg.hook}`
      addLog('in', `[hook-channel] ${key}`)
      setChannelState((s) => ({ ...s, hookServerMessages: [...s.hookServerMessages, key] }))
      if (msg.hook === 'onOpen') channel.close()
    })
  }, [addLog])

  const testMultiChannel = useCallback(async () => {
    addLog('system', 'Starting multi-channel test...')
    const { channel1, channel2 } = await openChannel(onChannelMulti)
    multiCh1Ref.current = channel1
    multiCh2Ref.current = channel2
    let ch1Prev = 0
    let ch2Prev = 0

    channel1.listen((val) => {
      addLog('in', `[multiCh1] ${val}`)
      const expected = ch1Prev + 1
      ch1Prev = val
      setChannelState((s) => ({
        ...s,
        multiCh1LastVal: val,
        multiCh1IsMonotonic: s.multiCh1IsMonotonic !== false && val === expected,
      }))
    })
    channel2.listen((val) => {
      addLog('in', `[multiCh2] ${val}`)
      const expected = ch2Prev + 100
      ch2Prev = val
      setChannelState((s) => ({
        ...s,
        multiCh2LastVal: val,
        multiCh2IsMonotonic: s.multiCh2IsMonotonic !== false && val === expected,
      }))
      if (val >= 300) {
        channel1.close()
        channel2.close()
        multiCh1Ref.current = null
        multiCh2Ref.current = null
      }
    })
  }, [addLog])

  const testClientAbortServer = useCallback(async () => {
    if (clientAbortServerChannelRef.current && !clientAbortServerChannelRef.current.isClosed) {
      const channelId = channelState.clientAbortServerChannelId
      clientAbortServerChannelRef.current.abort({ reason: 'client-abort' })
      clientAbortServerChannelRef.current = null
      addLog('system', `client abort() sent for channel ${channelId}`)
      return
    }

    addLog('system', 'Starting client-abort-server test...')
    const { channel, channelId } = await openChannel(onChannelClientAbortInstrument)
    clientAbortServerChannelRef.current = channel
    setChannelState((s) => ({ ...s, clientAbortServerChannelId: channelId }))
    channel.abort({ reason: 'client-abort' })
    clientAbortServerChannelRef.current = null
    addLog('system', `client abort() sent for channel ${channelId}`)
  }, [addLog, channelState.clientAbortServerChannelId])

  const openClientAbortServerChannel = useCallback(async () => {
    addLog('system', 'Starting client-abort-server test...')
    const { channel, channelId } = await openChannel(onChannelClientAbortInstrument)
    channel.onOpen(() => {
      addLog('system', `client-abort-server channel acknowledged: ${channelId}`)
      setChannelState((s) => ({ ...s, clientAbortServerOnOpenFired: true }))
    })
    clientAbortServerChannelRef.current = channel
    setChannelState((s) => ({ ...s, clientAbortServerChannelId: channelId, clientAbortServerOnOpenFired: false }))
    addLog('system', `client-abort-server channel opened: ${channelId}`)
  }, [addLog])

  const testEarlyClose = useCallback(async () => {
    addLog('system', 'Starting early-close test...')
    const { channel, channelId } = await openChannel(onChannelHookInstrument)
    setChannelState((s) => ({ ...s, earlyCloseChannelId: channelId }))
    channel.close()
    addLog('system', `early close() sent for channel ${channelId}`)
  }, [addLog])

  const testBinary = useCallback(async () => {
    addLog('system', 'Starting binary round-trip test...')
    const { channel } = await openChannel(onChannelBinary)
    binaryChannelRef.current = channel
    const PATTERN_SIZE = 256
    const REPEAT = 4096 // 1 MB
    const pattern = new Uint8Array(PATTERN_SIZE)
    for (let i = 0; i < PATTERN_SIZE; i++) pattern[i] = i
    const chunks = Array.from({ length: REPEAT }, () => pattern)
    const sent = new Uint8Array(await new Blob(chunks).arrayBuffer())
    channel.listenBinary((received) => {
      let ok = received.length === sent.length
      if (ok) {
        for (let i = 0; i < sent.length; i++) {
          if (received[i] !== sent[i]) {
            ok = false
            break
          }
        }
      }
      addLog('system', `binary round-trip: ${received.length} bytes received, match=${ok}`)
      setChannelState((s) => ({ ...s, binaryRoundTripOk: ok, binaryByteCount: received.length }))
      channel.close()
      binaryChannelRef.current = null
    })
    channel.sendBinary(sent)
    addLog('out', `[binary] sent ${sent.length} bytes (1 MB)`)
  }, [addLog])

  const testAckListenerAbort = useCallback(async () => {
    addLog('system', 'Starting ack-listener-abort test...')
    const { channel } = await openChannel(onChannelAckListenerAbort)
    ackListenerAbortChannelRef.current = channel
    try {
      await channel.send('trigger', { ack: true })
      addLog('system', 'ack-listener-abort: send() unexpectedly resolved')
    } catch (err: any) {
      addLog(
        'system',
        `ack-listener-abort: send() rejected — isAbort=${err instanceof TelefuncAbort} abortValue=${JSON.stringify(err?.abortValue)}`,
      )
      setChannelState((s) => ({
        ...s,
        ackListenerAbortErr: { isAbort: err instanceof TelefuncAbort, abortValue: err?.abortValue ?? null },
      }))
    } finally {
      ackListenerAbortChannelRef.current = null
    }
  }, [addLog])

  const readHeldBytes = useCallback(async () => {
    const heldBytes = await onChannelHeldBytes()
    setChannelState((s) => ({ ...s, heldBytes }))
  }, [])

  const testListenerAbortHolds = useCallback(async () => {
    const { channel } = await openChannel(onChannelListenerAbortHolds)
    const closed = new Promise((resolve) => channel.onClose(resolve))
    void channel.send('stop')
    await closed
    setChannelState((s) => ({ ...s, listenerAborted: true }))
  }, [])

  const testLateAnswerHolds = useCallback(async () => {
    const { channel } = await openChannel(onChannelLateAnswerHolds)
    channel.send('late', { ack: true }).catch(() => {})
    await channel.send('arrived', { ack: true })
    setChannelState((s) => ({ ...s, lateAnswerAsked: true }))
  }, [])

  const testAckListenerBug = useCallback(async () => {
    addLog('system', 'Starting ack-listener-bug test...')
    const { channel } = await openChannel(onChannelAckListenerBug)
    ackListenerBugChannelRef.current = channel
    try {
      await channel.send('bug', { ack: true })
      addLog('system', 'ack-listener-bug: send() unexpectedly resolved')
    } catch (err: any) {
      addLog('system', `ack-listener-bug: send() rejected — ${err?.message ?? err?.name ?? 'unknown'}`)
      setChannelState((s) => ({ ...s, ackListenerBugErr: err?.message ?? err?.name ?? 'unknown' }))
    }
    const followupAck = await channel.send('ok', { ack: true })
    addLog('system', `ack-listener-bug follow-up ack: ${JSON.stringify(followupAck)}`)
    setChannelState((s) => ({ ...s, ackListenerBugRecoveryAck: String(followupAck) }))
    channel.close()
    ackListenerBugChannelRef.current = null
  }, [addLog])

  const testClientAckListenerBug = useCallback(async () => {
    addLog('system', 'Starting client-ack-listener-bug test...')
    const { channel, channelId } = await openChannel(onChannelClientAckListenerBug)
    clientAckListenerBugChannelRef.current = channel
    setChannelState((s) => ({ ...s, clientAckListenerBugChannelId: channelId }))
    channel.listen((msg) => {
      if (msg === 'bug') throw new Error('client-listener-bug')
      return `client-ack:${msg}`
    })
    channel.onClose(() => {
      clientAckListenerBugChannelRef.current = null
    })
  }, [addLog])

  const testServerPendingAckAbort = useCallback(async () => {
    addLog('system', 'Starting server-pending-ack-abort test...')
    const { channel, channelId } = await openChannel(onChannelServerPendingAckAbort)
    serverPendingAckAbortChannelRef.current = channel
    setChannelState((s) => ({ ...s, serverPendingAckAbortChannelId: channelId }))
    channel.listen(() => new Promise(() => {}))
    channel.onClose((err) => {
      const e = err as any
      addLog('system', `server-pending-ack-abort onClose: isAbort=${e instanceof TelefuncAbort}`)
      serverPendingAckAbortChannelRef.current = null
    })
  }, [addLog])

  const testAbortThenSend = useCallback(async () => {
    addLog('system', 'Starting server abort-then-send test...')
    const { channel, channelId } = await openChannel(onChannelAbortThenSend)
    abortThenSendChannelRef.current = channel
    setChannelState((s) => ({ ...s, abortThenSendChannelId: channelId }))
    channel.onClose(() => {
      abortThenSendChannelRef.current = null
    })
  }, [addLog])

  const testPendingAckAbort = useCallback(async () => {
    addLog('system', 'Starting server pending-ack-abort test...')
    const { channel, channelId } = await openChannel(onChannelPendingAckAbort)
    pendingAckAbortChannelRef.current = channel
    setChannelState((s) => ({ ...s, pendingAckAbortChannelId: channelId }))
    channel.onClose(() => {
      pendingAckAbortChannelRef.current = null
    })
  }, [addLog])

  const testClientAbortThenSend = useCallback(async () => {
    addLog('system', 'Starting client abort-then-send test...')
    const { channel } = await openChannel(onChannelClientAbortThenSend)
    clientAbortThenSendChannelRef.current = channel
    channel.onOpen(() => {
      channel.abort()
      try {
        channel.send('test')
      } catch (err: any) {
        setChannelState((s) => ({ ...s, clientAbortThenSendErr: err?.name ?? 'unknown' }))
      } finally {
        clientAbortThenSendChannelRef.current = null
      }
    })
  }, [addLog])

  const testClientPendingAckClose = useCallback(async () => {
    addLog('system', 'Starting client pending-ack-close test...')
    const { channel } = await openChannel(onChannelClientPendingAckClose)
    clientPendingAckCloseChannelRef.current = channel
    channel.onOpen(async () => {
      const p = channel.send('test', { ack: true })
      channel.close()
      try {
        await p
      } catch (err: any) {
        setChannelState((s) => ({ ...s, clientPendingAckCloseErr: err?.name ?? 'unknown' }))
      } finally {
        clientPendingAckCloseChannelRef.current = null
      }
    })
  }, [addLog])

  const testPeerShorterClose = useCallback(async () => {
    const { channel, channelId } = await openChannel(onChannelPeerShorterClose)
    channel.listen(() => {
      void channel.close({ timeout: 1_000 })
    })
    channel.onOpen(() => {
      channel.send('hold', { ack: true }).catch(() => {})
    })
    setChannelState((s) => ({ ...s, peerShorterCloseChannelId: channelId }))
  }, [])

  const testLongerCloseAfterPeer = useCallback(async () => {
    const { channel } = await openChannel(onChannelLongerCloseAfterPeer)
    channel.onClose(() => new Promise(() => {}))
    channel.onOpen(async () => {
      void channel.send('close')
      while (!channel.isClosed) await new Promise((resolve) => setTimeout(resolve, 10))
      const start = performance.now()
      await channel.close({ timeout: 60_000 })
      setChannelState((s) => ({ ...s, longerCloseAfterPeerMs: Math.round(performance.now() - start) }))
    })
  }, [])

  const openClientPendingAckCloseReconnectChannel = useCallback(async () => {
    addLog('system', 'Starting client pending-ack-close reconnect test...')
    const { channel, channelId } = await openChannel(onChannelClientPendingAckCloseReconnect)
    channel.onOpen(() => {
      addLog('system', `client-pending-ack-close reconnect channel acknowledged: ${channelId}`)
      setChannelState((s) => ({ ...s, clientPendingAckCloseReconnectOnOpenFired: true }))
    })
    clientPendingAckCloseReconnectChannelRef.current = channel
    setChannelState((s) => ({
      ...s,
      clientPendingAckCloseReconnectChannelId: channelId,
      clientPendingAckCloseReconnectOnOpenFired: false,
      clientPendingAckCloseReconnectErr: null,
    }))
    addLog('system', `client-pending-ack-close reconnect channel opened: ${channelId}`)
  }, [addLog])

  const testClientPendingAckCloseReconnect = useCallback(async () => {
    const channel = clientPendingAckCloseReconnectChannelRef.current
    const channelId = channelState.clientPendingAckCloseReconnectChannelId
    if (!channel || channel.isClosed) return
    addLog('system', `queueing send({ ack: true }) + close() for channel ${channelId}`)
    const ackPromise = channel.send('offline-close', { ack: true })
    // Made offline, the close waits for the page to be back: its timeout is past any test's, so it doesn't count how
    // long the page stays offline, which in Docker includes the proxy's restart.
    const closePromise = channel.close({ timeout: 300_000 })
    void closePromise.finally(() => {
      clientPendingAckCloseReconnectChannelRef.current = null
    })
    try {
      await ackPromise
      await closePromise
      setChannelState((s) => ({ ...s, clientPendingAckCloseReconnectErr: 'none' }))
    } catch (err: any) {
      setChannelState((s) => ({ ...s, clientPendingAckCloseReconnectErr: err?.name ?? 'unknown' }))
    }
  }, [addLog, channelState.clientPendingAckCloseReconnectChannelId])

  const openServerPendingAckCloseReconnectChannel = useCallback(async () => {
    addLog('system', 'Starting server pending-ack-close reconnect test...')
    const { channel, channelId } = await openChannel(onChannelServerPendingAckCloseReconnectOpen)
    channel.onOpen(() => {
      addLog('system', `server-pending-ack-close reconnect channel acknowledged: ${channelId}`)
      setChannelState((s) => ({ ...s, serverPendingAckCloseReconnectOnOpenFired: true }))
    })
    channel.listen((msg) => `ack:${msg}`)
    channel.onClose((err) => {
      serverPendingAckCloseReconnectChannelRef.current = null
      setChannelState((s) => ({ ...s, serverPendingAckCloseReconnectClientOnCloseClean: err === null }))
      addLog('system', `server-pending-ack-close reconnect channel closed — err=${err ? err.message : 'none'}`)
    })
    serverPendingAckCloseReconnectChannelRef.current = channel
    setChannelState((s) => ({
      ...s,
      serverPendingAckCloseReconnectChannelId: channelId,
      serverPendingAckCloseReconnectOnOpenFired: false,
      serverPendingAckCloseReconnectClientOnCloseClean: null,
    }))
    addLog('system', `server-pending-ack-close reconnect channel opened: ${channelId}`)
  }, [addLog])

  const testUpstreamReconnectOpen = useCallback(async () => {
    addLog('system', 'Opening upstream-reconnect channel...')
    const { channel, channelId } = await openChannel(onChannelUpstreamReconnect)
    upstreamReconnectChannelRef.current = channel
    upstreamReconnectSeqRef.current = 0
    setChannelState((s) => ({ ...s, upstreamReconnectChannelId: channelId }))
    addLog('system', `upstream channel ready: ${channelId}`)
  }, [addLog])

  const testUpstreamReconnectSend = useCallback(() => {
    const channel = upstreamReconnectChannelRef.current
    if (!channel || channel.isClosed) return
    const n = ++upstreamReconnectSeqRef.current
    channel.send(n)
    addLog('out', `[upstream] seq ${n}`)
  }, [addLog])

  const testNoListenerAckServer = useCallback(async () => {
    addLog('system', 'Starting no-listener-ack-server test...')
    const { channel, channelId } = await openChannel(onChannelNoListenerAckServer)
    noListenerAckServerChannelRef.current = channel
    setChannelState((s) => ({ ...s, noListenerAckServerChannelId: channelId }))
    // No listener — server's send({ ack: true }) should reject
    channel.onClose(() => {
      addLog('system', `no-listener-ack-server channel closed`)
    })
  }, [addLog])

  const testNoListenerAckClient = useCallback(async () => {
    addLog('system', 'Starting no-listener-ack-client test...')
    const { channel } = await openChannel(onChannelNoListenerAckClient)
    channel.onOpen(async () => {
      try {
        await channel.send('hello', { ack: true })
      } catch (err: any) {
        setChannelState((s) => ({ ...s, noListenerAckClientErr: err?.message ?? 'unknown' }))
      }
    })
  }, [addLog])

  const testShieldChannel = useCallback(async () => {
    addLog('system', 'Starting channel shield tests...')

    // ── A1/A2/B1/B2 — client sends, server validates incoming data ────────────
    {
      const { channel, getReceived } = await openChannel(onChannelShieldClient)
      await channel.opened

      // A1: valid no-ack — server listener should receive.
      await channel.send('hello')
      await channel.send('world')
      const afterValid = await getReceived()
      setChannelState((s) => ({ ...s, shieldClientSendNoAckReceived: afterValid }))

      // A2: invalid no-ack — server silently drops; client.send doesn't throw.
      let threw = false
      try {
        await (channel.send as any)(12345)
      } catch {
        threw = true
      }
      const afterInvalid = await getReceived()
      setChannelState((s) => ({
        ...s,
        shieldClientSendNoAckInvalidReceived: afterInvalid,
        shieldClientSendNoAckInvalidThrew: threw,
      }))

      // B1: valid with ack — returns string length.
      const ack = await channel.send('hi!', { ack: true })
      setChannelState((s) => ({ ...s, shieldClientSendAckValid: ack }))

      // B2: invalid with ack — rejects with shield error.
      try {
        await (channel.send as any)(42, { ack: true })
        setChannelState((s) => ({ ...s, shieldClientSendAckInvalidError: 'NO_ERROR' }))
      } catch (err: any) {
        setChannelState((s) => ({ ...s, shieldClientSendAckInvalidError: err?.message ?? 'unknown' }))
      }
    }

    // ── C1 — server sends, client listener returns valid ──────────────────────
    {
      const { channel, trigger, getOutcome } = await openChannel(onChannelShieldServerAck)
      channel.listen((msg: number) => `got-${msg}`)
      await trigger()
      const outcome = await getOutcome()
      setChannelState((s) => ({ ...s, shieldServerAckValid: outcome }))
      // The channel stays reachable until the server's send is answered: a GC pass would close it.
      void channel
    }

    // ── C2 — server sends, client listener returns invalid (wrong type) ───────
    {
      const { channel, trigger, getOutcome } = await openChannel(onChannelShieldServerAck)
      ;(channel.listen as any)((msg: number) => msg * 9) // returns number, expected string
      await trigger()
      const outcome = await getOutcome()
      setChannelState((s) => ({ ...s, shieldServerAckInvalid: outcome }))
      void channel
    }

    addLog('system', 'Shield tests complete.')
  }, [addLog])

  // Once the test says go, two more channels; the second comes while the RECONCILE naming the first is out, and the
  // page sends on it, then on the channel it had.
  const testSendOrder = useCallback(async () => {
    const id = crypto.randomUUID()
    const first = await openChannel(() => onChannelSendOrder(id))
    await first.opened
    await new Promise((go) => {
      window.sendOrderGo = go
      setChannelState((s) => ({ ...s, sendOrder: { id, sent: false } }))
    })
    await onChannelSendOrder(id)
    const newest = await onChannelSendOrder(id)
    void newest.send('c1')
    void first.send('a2')
    setChannelState((s) => ({ ...s, sendOrder: { id, sent: true } }))
  }, [])

  const testSelfRemovingListener = useCallback(async () => {
    const { channel, getServerSeen } = await openChannel(onChannelSelfRemovingListener)
    const pageSeen: string[] = []
    const unlisten = channel.listen((msg) => {
      pageSeen.push(`once:${msg}`)
      unlisten()
    })
    channel.listen((msg) => {
      pageSeen.push(`other:${msg}`)
    })
    await channel.opened
    await channel.send('one')
    await channel.send('two')
    for (let poll = 0; poll < 50; poll++) {
      const serverSeen = await getServerSeen()
      setChannelState((s) => ({ ...s, selfRemovingListener: { pageSeen: [...pageSeen], serverSeen } }))
      if (pageSeen.length >= 3 && serverSeen.length >= 3) break
      await new Promise((r) => setTimeout(r, 200))
    }
    channel.close()
  }, [])

  const testUnserializableAnswer = useCallback(async () => {
    const { channel, channelId } = await openChannel(onChannelUnserializableAnswer)
    channel.listen((msg) => {
      if (msg !== 'cyclic') return `client-ack:${msg}`
      const cyclic: { self?: unknown } = {}
      cyclic.self = cyclic
      return cyclic
    })
    const settle = (promise: Promise<unknown>) =>
      promise.then(
        (value) => `ok:${String(value)}`,
        (err: any) => `error:${err?.message}`,
      )
    const pageSend = await settle(channel.send('cyclic', { ack: true }))
    const pageFollowUp = await settle(channel.send('ok', { ack: true }))
    setChannelState((s) => ({
      ...s,
      unserializableAnswer: { channelId, pageSend, pageFollowUp, isClosed: channel.isClosed },
    }))
  }, [])

  const testOversize = useCallback(async () => {
    const { channel, channelId, limit, broadcast } = await openChannel(onChannelOversize)
    channel.listen((msg) => (msg === 'big' ? 'x'.repeat(limit + 1) : `client-ack:${msg}`))
    // The sends below take the page seconds on a busy machine: it attaches first, within the server's `connectTtl`.
    await channel.opened
    const thrown: string[] = []
    for (const send of [
      () => channel.sendBinary(new Uint8Array(limit + 1)),
      () => channel.send('x'.repeat(limit + 1)),
      () => broadcast.publishBinary(new Uint8Array(limit + 1)),
      () => broadcast.publish('x'.repeat(limit + 1)),
    ]) {
      try {
        void send()
        thrown.push('none')
      } catch (err: any) {
        thrown.push(err?.message ?? 'unknown')
      }
    }
    const followUp = String(await channel.send('ok', { ack: true }))
    const oversize = { channelId, thrown, followUp, isClosed: channel.isClosed, broadcastIsClosed: broadcast.isClosed }
    setChannelState((s) => ({ ...s, oversize }))
  }, [])

  const testLeftOpen = useCallback(async () => {
    const { channel } = await openChannel(onChannelOpenAnswer)
    await channel.opened
    setChannelState((s) => ({ ...s, leftOpen: true }))
  }, [])

  const testHeldBinary = useCallback(async () => {
    const { channel } = await openChannel(onChannelHeldBinary)
    const received: number[][] = []
    channel.listenBinary((data) => {
      received.push([...data])
      if (received.length === 4) {
        setChannelState((s) => ({ ...s, heldBinary: received }))
        channel.close()
      }
    })
  }, [])

  const testUnattachedFlood = useCallback(async () => {
    const unattachedFlood = await onChannelUnattachedFlood()
    setChannelState((s) => ({ ...s, unattachedFlood }))
  }, [])

  const testDurationLimits = useCallback(async () => {
    const thrown = (run: () => unknown) =>
      Promise.resolve()
        .then(run)
        .then(
          () => 'none',
          (err: any) => err?.name ?? 'unknown',
        )
    const longest = 2 ** 31 - 1
    const withContextThrown = await thrown(() =>
      withContext(onChannelPerSendAck, { channel: { idleTimeout: longest + 1 } }),
    )
    const { channel } = await openChannel(onChannelPerSendAck)
    const closeThrown = await thrown(() => channel.close({ timeout: longest + 1 }))
    const ack = String(await channel.send('still-open', { ack: true }))
    setChannelState((s) => ({ ...s, durationLimits: { withContext: withContextThrown, close: closeThrown, ack } }))
    channel.close()
  }, [])

  const testEndedValues = useCallback(async () => {
    const { channel, broadcast, generator } = await openChannel(onChannelEndedValues)
    await Promise.all([channel.close(), broadcast.close()])
    for await (const _ of generator);
    endedValuesRef.current = [new WeakRef(channel), new WeakRef(broadcast), new WeakRef(generator)]
    setChannelState((s) => ({ ...s, endedValuesReady: true }))
  }, [])

  const checkEndedValues = useCallback(() => {
    const endedValuesCollected = endedValuesRef.current.map((ref) => ref.deref() === undefined)
    setChannelState((s) => ({ ...s, endedValuesCollected }))
  }, [])

  const testSlowLink = useCallback(async () => {
    const { channel } = await openChannel(onChannelSlowLink)
    channel.listenBinary((data) => {
      setChannelState((s) => ({ ...s, slowLinkReceived: data.byteLength }))
      channel.close()
    })
    await channel.send(1_000_000)
  }, [])

  const testBinaryBurst = useCallback(async (count: number, awaited: boolean) => {
    setChannelState((s) => ({ ...s, binaryBurst: null }))
    const { channel, channelId } = await openChannel(onChannelBinaryBurst)
    const received: number[] = []
    const ended = new Promise<string | null>((resolve) => {
      channel.listenBinary((data) => {
        received.push(new DataView(data.buffer, data.byteOffset).getUint32(0))
        ;(window as unknown as { __burstReceived: number }).__burstReceived = received.length
      })
      channel.listen(() => resolve(null))
      channel.onClose((err) => resolve(err?.name ?? 'none'))
    })
    void channel.send({ count, awaited })
    const closeErr = await ended
    const inOrder = received.every((index, i) => index === i)
    setChannelState((s) => ({ ...s, binaryBurst: { channelId, received: received.length, inOrder, closeErr } }))
    channel.close()
  }, [])

  const testPaced = useCallback(async (run: { burst: number; tick: number; everyMs: number; ticks: number }) => {
    setChannelState((s) => ({ ...s, paced: null }))
    const { channel, channelId } = await openChannel(onChannelPaced)
    setChannelState((s) => ({ ...s, paced: { channelId, receivedBytes: 0, closeErr: null, ended: false } }))
    const expected = run.burst * 1024 * 1024 + run.ticks * run.tick
    let receivedBytes = 0
    const ended = new Promise<string | null>((resolve) => {
      channel.listenBinary((data) => {
        receivedBytes += data.byteLength
        if (receivedBytes === expected) resolve(null)
      })
      channel.onClose((err) => resolve(err?.name ?? 'none'))
    })
    void channel.send(run)
    const closeErr = await ended
    setChannelState((s) => ({ ...s, paced: { channelId, receivedBytes, closeErr, ended: true } }))
    channel.close()
  }, [])

  const testTextBurst = useCallback(async (mode: 'unawaited' | 'awaited' | 'acks', count: number) => {
    setChannelState((s) => ({ ...s, textBurst: null }))
    const { channel, channelId } = await openChannel(onChannelTextBurst)
    const received: number[] = []
    const ended = new Promise<string | null>((resolve) => {
      channel.listen((message) => {
        if (message === 'end') return resolve(null)
        received.push(Number.parseInt(message))
        if (received.length === count) resolve(null)
      })
      channel.onClose((err) => resolve(err?.name ?? 'none'))
    })
    void channel.send({ count, mode })
    const closeErr = await ended
    const inOrder = received.every((index, i) => index === i)
    setChannelState((s) => ({ ...s, textBurst: { channelId, received: received.length, inOrder, closeErr } }))
    channel.close()
  }, [])

  const testAwaitedFromOffline = useCallback(async () => {
    setChannelState((s) => ({ ...s, awaitedFromOffline: null }))
    const { channel, channelId } = await openChannel(onChannelAwaitedFromOffline)
    let received = 0
    const closeErr = await new Promise<string | null>((resolve) => {
      channel.listenBinary(() => {
        if (++received === 2) resolve(null)
      })
      channel.onClose((err) => resolve(err?.name ?? 'none'))
    })
    setChannelState((s) => ({ ...s, awaitedFromOffline: { channelId, received, closeErr } }))
    channel.close()
  }, [])

  const testOpenBurst = useCallback(async () => {
    setChannelState((s) => ({ ...s, openBurstReceived: null }))
    const { channel } = await openChannel(onChannelOpenBurst)
    let received = 0
    channel.listen(() => {
      if (++received < 2000) return
      setChannelState((s) => ({ ...s, openBurstReceived: received }))
      channel.close()
    })
  }, [])

  const testFreshBinary = useCallback(async () => {
    setChannelState((s) => ({ ...s, freshBinaryEchoed: null }))
    const { channel } = await openChannel(onChannelBinary)
    channel.listenBinary((received) => {
      setChannelState((s) => ({ ...s, freshBinaryEchoed: received.length }))
      channel.close()
    })
    channel.sendBinary(new Uint8Array(32 * 1024))
  }, [])

  const testHelloBesideBurst = useCallback(async () => {
    setChannelState((s) => ({ ...s, helloBesideBurst: false }))
    const { channel: burst } = await openChannel(onChannelBinaryBurst)
    const firstChunk = new Promise<void>((resolve) => burst.listenBinary(() => resolve()))
    void burst.send({ count: 4, awaited: false })
    await firstChunk
    const { channel } = await openChannel(onChannelOpenHello)
    channel.listen(() => {
      setChannelState((s) => ({ ...s, helloBesideBurst: true }))
      channel.close()
      burst.close()
    })
  }, [])

  const testLateOpenAbort = useCallback(async () => {
    const { channel } = await openChannel(onChannelLateOpenAbort)
    const outcome = await channel.closed
    showResult(
      '#channel-late-abort-result',
      outcome instanceof TelefuncAbort ? String(outcome.abortValue) : String(outcome),
    )
  }, [])

  const testBudgets = useCallback(async () => {
    const { bytes } = await openChannel(onChannelBudgets)
    showResult('#channel-budgets-result', JSON.stringify({ bytes: bytes.id }))
  }, [])

  const testAtLimit = useCallback(async () => {
    for (const kind of ['twoBytes', 'threeBytes', 'fourBytes'] as const) {
      for (const over of [false, true]) {
        const { channel } = await openChannel(() => onChannelAtLimit(kind, over))
        await channel.closed
      }
    }
  }, [])

  const testOwnBytes = useCallback(async () => {
    const { alone, beside } = await openChannel(onChannelOwnBytes)
    const report = (notOwn: Record<string, number>) => {
      const output = document.querySelector('#channel-own-bytes-result')!
      output.textContent = JSON.stringify({ ...JSON.parse(output.textContent || '{}'), ...notOwn })
    }
    listenOwnBytesAlone(alone, (notOwn) => report({ alone: notOwn }))
    listenOwnBytesBeside(beside, (notOwn) => report({ beside: notOwn }))
    await Promise.all([sendOwnBytes(alone), sendOwnBytes(beside)])
  }, [])

  const testOfflineBudgets = useCallback(async () => {
    const { channel } = await openChannel(onChannelOfflineBudgets)
    channel.listen(() => new Promise<void>((done) => setTimeout(done, 1000)))
    // The page's own: one more than the server holds for a channel is refused, and the next is answered.
    const refused = await channel.send('x'.repeat(3 * 1024 * 1024), { ack: true }).then(
      () => 'answered',
      (err: Error) => (err instanceof ChannelOverflowError ? 'ChannelOverflowError' : `${err.name}: ${err.message}`),
    )
    const next = await channel.send('next', { ack: true })
    const result = { id: channel.id, refused, next, isClosed: channel.isClosed }
    showResult('#channel-offline-budgets-result', JSON.stringify(result))
  }, [])

  const testCreditFailure = useCallback(async () => {
    const { channel } = await openChannel(onChannelCreditFailure)
    const sends = Array.from({ length: 300 }, () => channel.send('x'))
    channel.abort('capacity-failure')
    const results = await Promise.allSettled(sends)
    document.querySelector('#channel-credit-result')!.textContent = JSON.stringify({
      id: channel.id,
      resolved: results.every((r) => r.status === 'fulfilled'),
    })
  }, [])

  const testAckOwnership = useCallback(async () => {
    const { channel } = await openChannel(onChannelAckOwnership)
    const answer = await channel.send('one', { ack: true })
    const conflict = await channel.send('conflict', { ack: true }).then(
      () => false,
      () => true,
    )
    await channel.close()
    document.querySelector('#channel-ack-ownership-result')!.textContent = JSON.stringify({ answer, conflict })
  }, [])

  const testIteratorAck = useCallback(async () => {
    const output = document.querySelector('#channel-iterator-ack-result')!
    const results = []
    try {
      for (const direction of ['server', 'client'] as const) {
        for (const binary of [false, true]) {
          for (const mode of ['abort', 'return'] as const) {
            for (const answer of [false, true]) results.push(await runIteratorAck({ direction, binary, mode, answer }))
          }
        }
      }
      output.textContent = JSON.stringify(results)
    } catch (err) {
      output.textContent = String(err)
    }
  }, [])

  const testApi = useCallback(async () => {
    const output = document.querySelector('#channel-api-result')!
    try {
      const { channel } = await openChannel(onChannelApiProbe)
      await channel.opened
      const controller = new AbortController()
      let removedHeard = false
      const hear = () => {
        removedHeard = true
      }
      channel.listen(hear, { signal: controller.signal })
      channel.listenBinary(hear, { signal: controller.signal })
      channel.onClose(hear, { signal: controller.signal })
      controller.abort()
      channel.onOpen(hear, { signal: controller.signal })
      const iterator = channel.messages({ signal: controller.signal })
      const aborted = await iterator.next().then(
        () => false,
        () => true,
      )
      const messages = channel.messages()
      const first = messages.next()
      await channel.send('hello')
      const text = (await first).value
      const second = messages.next()
      await channel.sendBinary(new Uint8Array([1, 2, 3]))
      const binary = (await second).value
      await messages.return?.()
      await channel.close()
      await channel.closed
      output.textContent = JSON.stringify({
        text,
        binary: { type: binary.type, data: Array.from(binary.data) },
        aborted,
        removedHeard,
      })
    } catch (err) {
      output.textContent = String(err)
    }
  }, [])

  // Once the channel opened, an onOpen runs at once; once it closed, an onClose runs at once with the Abort it ended with.
  const testLateCallbacks = useCallback(async () => {
    setChannelState((s) => ({ ...s, lateCallbacks: null }))
    const { channel, channelId } = await openChannel(onChannelLateCallbacks)
    channel.listen(() => {
      let onOpen = false
      channel.onOpen(() => {
        onOpen = true
      })
      channel.onClose(() => {
        setTimeout(() => {
          let onCloseAbortValue: unknown = 'not run'
          channel.onClose((err) => {
            onCloseAbortValue = err instanceof TelefuncAbort ? err.abortValue : (err?.message ?? 'none')
          })
          setChannelState((s) => ({ ...s, lateCallbacks: { channelId, onOpen, onCloseAbortValue } }))
        })
      })
      channel.abort('bye')
    })
  }, [])

  const testOpenAbort = useCallback(async () => {
    setChannelState((s) => ({ ...s, openAbort: null }))
    const { channel, channelId } = await openChannel(onChannelOpenAbort)
    channel.onClose((err) => {
      const abortValue = err instanceof TelefuncAbort ? err.abortValue : (err?.message ?? 'none')
      setChannelState((s) => ({ ...s, openAbort: { channelId, abortValue } }))
    })
  }, [])

  const testSmallPush = useCallback(async () => {
    setChannelState((s) => ({ ...s, smallPushReceived: null }))
    const { channel } = await openChannel(onChannelSmallPush)
    const received: number[] = []
    channel.listen((seq) => {
      received.push(seq)
      if (received.length < 60) return
      setChannelState((s) => ({ ...s, smallPushReceived: received }))
      channel.close()
    })
    await channel.send(60)
  }, [])

  const testManyListeners = useCallback(async () => {
    setChannelState((s) => ({ ...s, manyListenersMs: null }))
    const { channel } = await openChannel(onChannelManyListeners)
    const start = performance.now()
    const removes = Array.from({ length: 100_000 }, () => channel.listen(() => {}))
    for (const remove of removes) remove()
    const page = Math.round(performance.now() - start)
    setChannelState((s) => ({ ...s, manyListenersMs: { page, server: null } }))
    const server = await channel.send(100_000, { ack: true })
    setChannelState((s) => ({ ...s, manyListenersMs: { page, server } }))
    channel.close()
  }, [])

  const testLinkShare = useCallback(async () => {
    setChannelState((s) => ({ ...s, linkShare: null }))
    const { download, ping } = await openChannel(onChannelLinkShare)
    let downloaded = 0
    let resolveStarted!: () => void
    const started = new Promise<void>((resolve) => (resolveStarted = resolve))
    download.listenBinary((data) => {
      downloaded += data.byteLength
      if (downloaded >= 2_000_000) resolveStarted()
    })
    void download.send(100_000_000)
    await started
    const pingMs: number[] = []
    for (let i = 0; i < 3; i++) {
      const start = performance.now()
      await ping.send('ping', { ack: true })
      pingMs.push(Math.round(performance.now() - start))
    }
    setChannelState((s) => ({ ...s, linkShare: { pingMs, downloaded } }))
    download.close()
    ping.close()
  }, [])

  const testAcrossFlip = useCallback(async () => {
    const { key, broadcast, control } = await openChannel(onChannelAcrossFlip)
    const received: number[] = []
    broadcast.subscribe((body) => {
      received.push(body.length)
      setChannelState((s) => ({ ...s, acrossFlip: { received: [...received] } }))
    })
    window.publishAcrossFlip = (bytes) => onPublishAcrossFlip(key, bytes)
    window.sendAcrossFlip = () => control.send('after-flip')
    setChannelState((s) => ({ ...s, acrossFlip: { received } }))
  }, [])

  const testSlowUplink = useCallback(async () => {
    setChannelState((s) => ({ ...s, slowUplink: null }))
    const { upload, ticks } = await openChannel(onChannelSlowUplink)
    let lastTick = performance.now()
    let longestTickGapMs = 0
    ticks.listen(() => {
      const now = performance.now()
      longestTickGapMs = Math.max(longestTickGapMs, now - lastTick)
      lastTick = now
    })
    let midUpload!: () => void
    const answered = (async () => {
      await new Promise<void>((resolve) => {
        midUpload = resolve
      })
      const { channel } = await openChannel(onChannelOpenAnswer)
      const answer = await channel.send('hi', { ack: true })
      channel.close()
      return answer
    })()
    const chunk = new Uint8Array(16 * 1024)
    for (let sent = 0; sent < 2 * 1024 * 1024; sent += chunk.byteLength) {
      // The second channel opens while 1.75 MiB is still to send.
      if (sent === 256 * 1024) midUpload()
      await upload.sendBinary(chunk)
    }
    const uploaded = await upload.send('received', { ack: true })
    const slowUplink = { uploaded, opened: await answered, longestTickGapMs: Math.round(longestTickGapMs) }
    setChannelState((s) => ({ ...s, slowUplink }))
    upload.close()
    ticks.close()
  }, [])

  const testUplinkOrder = useCallback(async () => {
    const { bulk, small } = await openChannel(onChannelUplinkOrder)
    // The page measures the link's rate from what it sends on it first.
    await bulk.sendBinary(new Uint8Array(64 * 1024), { ack: true })
    void bulk.sendBinary(new Uint8Array(300_000), { ack: false })
    void bulk.send('tail')
    void small.send('small')
  }, [])

  // ── Render ───────────────────────────────────────────────────────────────

  return (
    <div>
      {hydrated && <span id="hydrated" />}
      <pre id="channel-state">{JSON.stringify(channelState)}</pre>

      <div className="p-4 border-b border-zinc-200">
        <h1 className="text-lg font-semibold mb-3">Channel Test</h1>
        <div className="flex gap-2 flex-wrap">
          <button
            id="channel-connect"
            type="button"
            onClick={connect}
            disabled={connected}
            className="px-3 py-1.5 text-sm rounded bg-emerald-600 text-white disabled:opacity-40 hover:bg-emerald-700"
          >
            Connect
          </button>
          <button
            id="channel-disconnect"
            type="button"
            onClick={disconnect}
            disabled={!connected || disconnecting}
            className="px-3 py-1.5 text-sm rounded bg-red-600 text-white disabled:opacity-40 hover:bg-red-700 inline-flex items-center gap-2"
          >
            {disconnecting && (
              <span className="w-3 h-3 rounded-full border-2 border-white/40 border-t-white animate-spin" />
            )}
            {disconnecting ? 'Disconnecting…' : 'Disconnect'}
          </button>
          <button
            id="channel-send-no-ack"
            type="button"
            onClick={sendEchoNoAck}
            disabled={!connected}
            className="px-3 py-1.5 text-sm rounded bg-amber-600 text-white disabled:opacity-40 hover:bg-amber-700"
          >
            Send No-Ack
          </button>
          <button
            id="channel-test-server-abort"
            type="button"
            onClick={testServerAbort}
            className="px-3 py-1.5 text-sm rounded bg-purple-600 text-white hover:bg-purple-700"
          >
            Test Server Abort
          </button>
          <button
            id="channel-test-client-abort"
            type="button"
            onClick={testClientAbort}
            disabled={!connected}
            className="px-3 py-1.5 text-sm rounded bg-orange-600 text-white disabled:opacity-40 hover:bg-orange-700"
          >
            Test Client abort(result)
          </button>
          <button
            id="channel-test-per-send-ack"
            type="button"
            onClick={testPerSendAck}
            className="px-3 py-1.5 text-sm rounded bg-teal-600 text-white hover:bg-teal-700"
          >
            Test Per-send Ack
          </button>
          <button
            id="channel-test-hooks"
            type="button"
            onClick={testHookInstrument}
            className="px-3 py-1.5 text-sm rounded bg-indigo-600 text-white hover:bg-indigo-700"
          >
            Test Hooks
          </button>
          <button
            id="channel-test-binary"
            type="button"
            onClick={testBinary}
            className="px-3 py-1.5 text-sm rounded bg-cyan-600 text-white hover:bg-cyan-700"
          >
            Test Binary
          </button>
          <button
            id="channel-test-multi"
            type="button"
            onClick={testMultiChannel}
            className="px-3 py-1.5 text-sm rounded bg-pink-600 text-white hover:bg-pink-700"
          >
            Test Multi Channel
          </button>
          <button
            id="channel-test-client-abort-server-open"
            type="button"
            onClick={openClientAbortServerChannel}
            className="px-3 py-1.5 text-sm rounded bg-rose-500 text-white hover:bg-rose-600"
          >
            Open Client Abort → Server
          </button>
          <button
            id="channel-test-client-abort-server"
            type="button"
            onClick={testClientAbortServer}
            className="px-3 py-1.5 text-sm rounded bg-rose-600 text-white hover:bg-rose-700"
          >
            Abort Client Abort → Server
          </button>
          <button
            id="channel-test-early-close"
            type="button"
            onClick={testEarlyClose}
            className="px-3 py-1.5 text-sm rounded bg-slate-600 text-white hover:bg-slate-700"
          >
            Test Early Close
          </button>
          <button
            id="channel-test-ack-listener-abort"
            type="button"
            onClick={testAckListenerAbort}
            className="px-3 py-1.5 text-sm rounded bg-fuchsia-600 text-white hover:bg-fuchsia-700"
          >
            Test Ack Listener Abort
          </button>
          <button id="channel-test-listener-abort-holds" type="button" onClick={testListenerAbortHolds}>
            Test Listener Abort Holds
          </button>
          <button id="channel-test-late-answer-holds" type="button" onClick={testLateAnswerHolds}>
            Test Late Answer Holds
          </button>
          <button id="channel-read-held-bytes" type="button" onClick={readHeldBytes}>
            Read Held Bytes
          </button>
          <button
            id="channel-test-ack-listener-bug"
            type="button"
            onClick={testAckListenerBug}
            className="px-3 py-1.5 text-sm rounded bg-fuchsia-500 text-white hover:bg-fuchsia-600"
          >
            Test Ack Listener Bug
          </button>
          <button
            id="channel-test-client-ack-listener-bug"
            type="button"
            onClick={testClientAckListenerBug}
            className="px-3 py-1.5 text-sm rounded bg-violet-500 text-white hover:bg-violet-600"
          >
            Test Client Ack Listener Bug
          </button>
          <button
            id="channel-test-server-pending-ack-abort"
            type="button"
            onClick={testServerPendingAckAbort}
            className="px-3 py-1.5 text-sm rounded bg-violet-600 text-white hover:bg-violet-700"
          >
            Test Server Pending Ack Abort
          </button>
          <button
            id="channel-test-abort-then-send"
            type="button"
            onClick={testAbortThenSend}
            className="px-3 py-1.5 text-sm rounded bg-lime-600 text-white hover:bg-lime-700"
          >
            Test Server Abort Then Send
          </button>
          <button
            id="channel-test-pending-ack-abort"
            type="button"
            onClick={testPendingAckAbort}
            className="px-3 py-1.5 text-sm rounded bg-yellow-600 text-white hover:bg-yellow-700"
          >
            Test Server Pending Ack Abort (2)
          </button>
          <button
            id="channel-test-client-abort-then-send"
            type="button"
            onClick={testClientAbortThenSend}
            className="px-3 py-1.5 text-sm rounded bg-green-600 text-white hover:bg-green-700"
          >
            Test Client Abort Then Send
          </button>
          <button
            id="channel-test-client-pending-ack-close"
            type="button"
            onClick={testClientPendingAckClose}
            className="px-3 py-1.5 text-sm rounded bg-sky-600 text-white hover:bg-sky-700"
          >
            Test Client Pending Ack Close
          </button>
          <button
            id="channel-test-peer-shorter-close"
            type="button"
            onClick={testPeerShorterClose}
            className="px-3 py-1.5 text-sm rounded bg-sky-600 text-white hover:bg-sky-700"
          >
            Test Peer Shorter Close
          </button>
          <button
            id="channel-test-longer-close-after-peer"
            type="button"
            onClick={testLongerCloseAfterPeer}
            className="px-3 py-1.5 text-sm rounded bg-sky-600 text-white hover:bg-sky-700"
          >
            Test Longer Close After Peer
          </button>
          <button
            id="channel-test-client-pending-ack-close-reconnect-open"
            type="button"
            onClick={openClientPendingAckCloseReconnectChannel}
            className="px-3 py-1.5 text-sm rounded bg-cyan-700 text-white hover:bg-cyan-800"
          >
            Open Client Pending Ack Close Reconnect
          </button>
          <button
            id="channel-test-client-pending-ack-close-reconnect"
            type="button"
            onClick={testClientPendingAckCloseReconnect}
            className="px-3 py-1.5 text-sm rounded bg-cyan-600 text-white hover:bg-cyan-700"
          >
            Test Client Pending Ack Close Reconnect
          </button>
          <button
            id="channel-server-pending-ack-close-reconnect-open"
            type="button"
            onClick={openServerPendingAckCloseReconnectChannel}
            className="px-3 py-1.5 text-sm rounded bg-violet-700 text-white hover:bg-violet-800"
          >
            Open Server Pending Ack Close Reconnect
          </button>
          <button
            id="channel-test-upstream-open"
            type="button"
            onClick={testUpstreamReconnectOpen}
            className="px-3 py-1.5 text-sm rounded bg-teal-600 text-white hover:bg-teal-700"
          >
            Open Upstream Channel
          </button>
          <button
            id="channel-test-upstream-send"
            type="button"
            onClick={testUpstreamReconnectSend}
            className="px-3 py-1.5 text-sm rounded bg-teal-700 text-white hover:bg-teal-800"
          >
            Send Upstream Seq
          </button>
          <button
            id="channel-test-no-listener-ack-server"
            type="button"
            onClick={testNoListenerAckServer}
            className="px-3 py-1.5 text-sm rounded bg-rose-600 text-white hover:bg-rose-700"
          >
            No Listener Ack (Server→Client)
          </button>
          <button
            id="channel-test-no-listener-ack-client"
            type="button"
            onClick={testNoListenerAckClient}
            className="px-3 py-1.5 text-sm rounded bg-rose-700 text-white hover:bg-rose-800"
          >
            No Listener Ack (Client→Server)
          </button>
          <button
            id="channel-test-shield"
            type="button"
            onClick={testShieldChannel}
            className="px-3 py-1.5 text-sm rounded bg-amber-700 text-white hover:bg-amber-800"
          >
            Shield Validation
          </button>
          <button
            id="channel-test-self-removing-listener"
            type="button"
            onClick={testSelfRemovingListener}
            className="px-3 py-1.5 text-sm rounded bg-emerald-700 text-white hover:bg-emerald-800"
          >
            Self-removing Listener
          </button>
          <button
            id="channel-test-send-order"
            type="button"
            onClick={testSendOrder}
            className="px-3 py-1.5 text-sm rounded bg-emerald-700 text-white hover:bg-emerald-800"
          >
            Send Order
          </button>
          <button
            id="channel-test-unserializable-answer"
            type="button"
            onClick={testUnserializableAnswer}
            className="px-3 py-1.5 text-sm rounded bg-red-700 text-white hover:bg-red-800"
          >
            Unserializable Ack Answer
          </button>
          <button
            id="channel-test-left-open"
            type="button"
            onClick={testLeftOpen}
            className="px-3 py-1.5 text-sm rounded bg-cyan-800 text-white hover:bg-cyan-900"
          >
            Open a Channel, Keep No Reference
          </button>
          <button
            id="channel-test-oversize"
            type="button"
            onClick={testOversize}
            className="px-3 py-1.5 text-sm rounded bg-orange-700 text-white hover:bg-orange-800"
          >
            Send Over 64 MiB
          </button>
          <button
            id="channel-test-held-binary"
            type="button"
            onClick={testHeldBinary}
            className="px-3 py-1.5 text-sm rounded bg-cyan-800 text-white hover:bg-cyan-900"
          >
            Binary Sent Before Attach
          </button>
          <button
            id="channel-test-duration-limits"
            type="button"
            onClick={testDurationLimits}
            className="px-3 py-1.5 text-sm rounded bg-stone-700 text-white hover:bg-stone-800"
          >
            Durations Past 2^31 ms
          </button>
          <button
            id="channel-test-ended-values"
            type="button"
            onClick={testEndedValues}
            className="px-3 py-1.5 text-sm rounded bg-neutral-600 text-white hover:bg-neutral-700"
          >
            End a Channel, Broadcast and Generator
          </button>
          <button
            id="channel-test-ended-values-check"
            type="button"
            onClick={checkEndedValues}
            className="px-3 py-1.5 text-sm rounded bg-neutral-700 text-white hover:bg-neutral-800"
          >
            Check They Were Collected
          </button>
          <button
            id="channel-test-slow-link"
            type="button"
            onClick={testSlowLink}
            className="px-3 py-1.5 text-sm rounded bg-sky-800 text-white hover:bg-sky-900"
          >
            1 MB Download
          </button>
          {(
            [
              ['unawaited', 32],
              ['unawaited', 200],
              ['unawaited', 400],
              ['awaited', 300],
            ] as const
          ).map(([mode, count]) => (
            <button
              key={`${mode}-${count}`}
              id={`channel-test-binary-burst-${mode}-${count}`}
              type="button"
              onClick={() => testBinaryBurst(count, mode === 'awaited')}
              className="px-3 py-1.5 text-sm rounded bg-sky-700 text-white hover:bg-sky-800"
            >
              Server Bursts {count} MiB ({mode})
            </button>
          ))}
          <BroadcastOverflow show={showState} />
          <BroadcastBehind show={showState} />
          <LossyKeepsUp show={showState} />
          <LossySends show={showState} />
          <LossyFromPage show={showState} />
          <LossyTicker show={showState} />
          <BroadcastBehindCloses show={showState} />
          <ChannelsQueued show={showState} />
          <AcksWaiting show={showState} />
          <BroadcastAwayShared show={showState} />
          <button
            id="channel-test-across-flip"
            type="button"
            onClick={testAcrossFlip}
            className="px-3 py-1.5 text-sm rounded bg-sky-700 text-white hover:bg-sky-800"
          >
            Broadcast Across The Upgrade's Flip
          </button>
          <button
            id="channel-test-awaited-from-offline"
            type="button"
            onClick={testAwaitedFromOffline}
            className="px-3 py-1.5 text-sm rounded bg-sky-700 text-white hover:bg-sky-800"
          >
            Server Awaits 3 Large Messages From Before The Page Attaches
          </button>
          {(
            [
              ['outrun', { burst: 0, tick: 1024 * 1024, everyMs: 50, ticks: 1000 }],
              ['drains', { burst: 8, tick: 16 * 1024, everyMs: 100, ticks: 30 }],
            ] as const
          ).map(([name, run]) => (
            <button
              key={name}
              id={`channel-test-paced-${name}`}
              type="button"
              onClick={() => testPaced(run)}
              className="px-3 py-1.5 text-sm rounded bg-sky-700 text-white hover:bg-sky-800"
            >
              Server Sends Paced ({name})
            </button>
          ))}
          {(
            [
              ['unawaited', 6000],
              ['awaited', 6000],
              ['acks', 18000],
            ] as const
          ).map(([mode, count]) => (
            <button
              key={`${mode}-${count}`}
              id={`channel-test-text-burst-${mode}-${count}`}
              type="button"
              onClick={() => testTextBurst(mode, count)}
              className="px-3 py-1.5 text-sm rounded bg-sky-700 text-white hover:bg-sky-800"
            >
              Server Bursts {count} × {mode === 'acks' ? 64 : 16} KiB ({mode})
            </button>
          ))}
          <button
            id="channel-test-open-burst"
            type="button"
            onClick={testOpenBurst}
            className="px-3 py-1.5 text-sm rounded bg-sky-700 text-white hover:bg-sky-800"
          >
            Server Sends 500 Small Messages as It Opens
          </button>
          <button
            id="channel-test-fresh-binary"
            type="button"
            onClick={testFreshBinary}
            className="px-3 py-1.5 text-sm rounded bg-sky-700 text-white hover:bg-sky-800"
          >
            Page Sends 32 KiB First
          </button>
          <button
            id="channel-test-hello-beside-burst"
            type="button"
            onClick={testHelloBesideBurst}
            className="px-3 py-1.5 text-sm rounded bg-sky-700 text-white hover:bg-sky-800"
          >
            Server Says Hello as a Channel Opens Beside a 4 MiB Burst
          </button>
          <button id="channel-test-ack-ownership" onClick={testAckOwnership}>
            Test acknowledgement ownership
          </button>
          <output id="channel-ack-ownership-result" />
          <button
            id="channel-test-config-checks"
            onClick={async () => {
              const checks = await onChannelConfigChecks()
              const result = document.querySelector('#channel-config-checks-result')
              if (!result) throw new Error('no #channel-config-checks-result')
              result.textContent = JSON.stringify(checks)
            }}
          >
            Test what config.channel refuses
          </button>
          <output id="channel-config-checks-result" />
          <button id="channel-test-budgets" onClick={testBudgets}>
            Test send budgets
          </button>
          <output id="channel-budgets-result" />
          <button id="channel-test-at-limit" onClick={testAtLimit}>
            Test a send of multi-byte text at the byte budget
          </button>
          <button id="channel-test-own-bytes" onClick={testOwnBytes}>
            Test that each binary listener gets bytes of its own
          </button>
          <output id="channel-own-bytes-result" />
          <button id="channel-test-offline-budgets" onClick={testOfflineBudgets}>
            Test send budgets on sends made before the page attaches
          </button>
          <output id="channel-offline-budgets-result" />
          <button id="channel-test-credit" onClick={testCreditFailure}>
            Test failed credit waits
          </button>
          <output id="channel-credit-result" />
          <button id="channel-test-late-open-abort" onClick={testLateOpenAbort}>
            Test late open abort
          </button>
          <output id="channel-late-abort-result" />
          <button id="channel-test-iterator-ack" onClick={testIteratorAck}>
            Cancel iteration during acknowledgement
          </button>
          <output id="channel-iterator-ack-result" />
          <button id="channel-test-api" onClick={testApi}>
            Test channel API
          </button>
          <output id="channel-api-result" />
          <button
            id="channel-test-late-callbacks"
            type="button"
            onClick={testLateCallbacks}
            className="px-3 py-1.5 text-sm rounded bg-sky-700 text-white hover:bg-sky-800"
          >
            Callbacks Registered Late
          </button>
          <button
            id="channel-test-open-abort"
            type="button"
            onClick={testOpenAbort}
            className="px-3 py-1.5 text-sm rounded bg-sky-700 text-white hover:bg-sky-800"
          >
            onOpen Throws Abort
          </button>
          <button
            id="channel-test-small-push"
            type="button"
            onClick={testSmallPush}
            className="px-3 py-1.5 text-sm rounded bg-sky-700 text-white hover:bg-sky-800"
          >
            Server Pushes 60 Small Messages
          </button>
          <button
            id="channel-test-link-share"
            type="button"
            onClick={testLinkShare}
            className="px-3 py-1.5 text-sm rounded bg-sky-700 text-white hover:bg-sky-800"
          >
            Ping Beside a Download
          </button>
          <PublishesBehind show={showState} />
          <button
            id="channel-test-slow-uplink"
            type="button"
            onClick={testSlowUplink}
            className="px-3 py-1.5 text-sm rounded bg-sky-700 text-white hover:bg-sky-800"
          >
            Upload 2 MiB Beside Ticks
          </button>
          <button
            id="channel-test-uplink-order"
            type="button"
            onClick={testUplinkOrder}
            className="px-3 py-1.5 text-sm rounded bg-sky-700 text-white hover:bg-sky-800"
          >
            Send Small Beside a 300 kB Upload
          </button>
          <button
            id="channel-test-many-listeners"
            type="button"
            onClick={testManyListeners}
            className="px-3 py-1.5 text-sm rounded bg-sky-700 text-white hover:bg-sky-800"
          >
            100k Listeners Added and Removed
          </button>
          <button
            id="channel-test-unattached-flood"
            type="button"
            onClick={testUnattachedFlood}
            className="px-3 py-1.5 text-sm rounded bg-stone-600 text-white hover:bg-stone-700"
          >
            Flood Unattached Channel
          </button>
        </div>
      </div>

      {connected && (
        <div className="p-4 border-b border-zinc-200">
          <div className="flex gap-2">
            <input
              id="channel-echo-input"
              type="text"
              value={echoInput}
              onChange={(e) => setEchoInput(e.target.value)}
              onKeyDown={(e) => e.key === 'Enter' && sendEcho()}
              placeholder="Type a message to echo..."
              className="flex-1 px-3 py-1.5 text-sm border border-zinc-300 rounded focus:outline-none focus:border-zinc-500"
            />
            <button
              id="channel-echo-send"
              type="button"
              onClick={sendEcho}
              className="px-3 py-1.5 text-sm rounded bg-zinc-800 text-white hover:bg-zinc-900"
            >
              Send Echo
            </button>
          </div>
        </div>
      )}

      <div className="h-64 overflow-y-auto p-4 font-mono text-xs">
        {logs.map((log) => (
          <div key={log.id} className="mb-1 flex gap-2">
            <span className="text-zinc-400 shrink-0">{log.time}</span>
            <span
              className={
                log.direction === 'in'
                  ? 'text-emerald-600'
                  : log.direction === 'out'
                    ? 'text-blue-600'
                    : 'text-zinc-500 italic'
              }
            >
              {log.direction === 'in' ? '◂' : log.direction === 'out' ? '▸' : '●'} {log.text}
            </span>
          </div>
        ))}
        <div ref={bottomRef} />
      </div>
    </div>
  )
}
