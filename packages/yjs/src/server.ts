export { yjsExtension }

import { Broadcast, config } from 'telefunc'
import type { ChannelBase, ReplacerType, ServerReplacerContext, TelefuncServerExtension } from 'telefunc'
import { getOrCreate } from 'telefunc/__internal'
import * as Y from 'yjs'
import {
  applyAwarenessUpdate,
  encodeAwarenessUpdate,
  removeAwarenessStates,
  type Awareness,
} from 'y-protocols/awareness'
import {
  PEER_ID_BYTES,
  SERIALIZER_PREFIX_YAWARENESS,
  SERIALIZER_PREFIX_YDOC,
  TAG_AWARENESS,
  TAG_AWARENESS_QUERY,
  TAG_SYNC_STEP_1,
  TAG_SYNC_STEP_2,
  createReliableSender,
  equalPeerId,
  getGlobalObject,
  isAwareness,
  isReadOnlyDoc,
  isYDoc,
  packFrame,
  packPeerFrame,
  randomPeerId,
  sendLossy,
  toBase64,
  type AwarenessContract,
  type AwarenessMetadata,
  type DocContract,
  type DocMetadata,
} from './shared.js'

const RESPONSE_DOC_KEYS = Symbol.for('@telefunc/yjs/responseDocKeys')
const REMOTE_ORIGIN = Symbol.for('@telefunc/yjs/remote')
const DISCONNECT_ORIGIN = Symbol.for('@telefunc/yjs/disconnect')

const bindingOrigins = getGlobalObject('bindingOrigins', () => new WeakSet<object>())
const activeDocBindings = getGlobalObject('activeDocBindings', () => new WeakMap<Y.Doc, Set<object>>())
const activeAwarenessBindings = getGlobalObject('activeAwarenessBindings', () => new WeakMap<Awareness, Set<object>>())

function addBinding<T extends object>(map: WeakMap<T, Set<object>>, target: T, token: object) {
  let set = map.get(target)
  if (!set) {
    set = new Set<object>()
    map.set(target, set)
  }
  set.add(token)
  bindingOrigins.add(token)
}

function removeBinding<T extends object>(map: WeakMap<T, Set<object>>, target: T, token: object): number {
  const set = map.get(target)
  if (!set) return 0
  set.delete(token)
  if (set.size === 0) map.delete(target)
  return set.size
}

function isPrimaryBinding<T extends object>(map: WeakMap<T, Set<object>>, target: T, token: object): boolean {
  const set = map.get(target)
  if (!set) return false
  for (const first of set) return first === token
  return false
}

function isBindingOrigin(origin: unknown): boolean {
  return typeof origin === 'object' && origin !== null && bindingOrigins.has(origin)
}

function getResponseDocKey(doc: Y.Doc, context: ServerReplacerContext): string {
  const keys = context.responseState(RESPONSE_DOC_KEYS, () => new Map<object, string>())
  return getOrCreate(keys, doc, () => crypto.randomUUID())
}

async function publishReliable(key: string, frame: Uint8Array, onFailure: () => void): Promise<void> {
  try {
    await Broadcast.publishBinary(key, frame)
  } catch {
    onFailure()
  }
}

async function publishLossy(key: string, frame: Uint8Array): Promise<void> {
  try {
    await Broadcast.publishBinary(key, frame, { lossy: true })
  } catch {
    // Lossy presence frames may drop when the backend closes or overflows.
  }
}

/** Wires a server `Y.Doc` to its browser channel and to `Broadcast` keyed by `doc.guid` across isolates/servers. */
function wireServerDoc(doc: Y.Doc, channel: ChannelBase<any, any>, isReadOnly: boolean) {
  let closing = false
  const binding = {}
  const peerId = randomPeerId()
  const broadcastKey = `yjs:doc:${doc.guid}`
  addBinding(activeDocBindings, doc, binding)

  const fail = () => {
    if (closing) return
    detach()
    channel.abort()
  }

  const sender = createReliableSender(channel, fail)

  const onUpdate = (update: Uint8Array, origin: unknown) => {
    if (closing) return
    if (origin !== binding && !channel.isClosed) {
      sender.send(packFrame(TAG_SYNC_STEP_2, update))
    }
    if (
      origin === binding ||
      (origin !== REMOTE_ORIGIN && !isBindingOrigin(origin) && isPrimaryBinding(activeDocBindings, doc, binding))
    ) {
      void publishReliable(broadcastKey, packPeerFrame(TAG_SYNC_STEP_2, peerId, update), fail)
    }
  }

  const unsubChannel = channel.listenBinary((frame) => {
    if (closing || frame.byteLength === 0) return
    const tag = frame[0]
    const payload = frame.subarray(1)
    if (tag === TAG_SYNC_STEP_1) {
      const diff = Y.encodeStateAsUpdate(doc, payload)
      if (diff.byteLength > 2) sender.send(packFrame(TAG_SYNC_STEP_2, diff))
      return
    }
    if (tag === TAG_SYNC_STEP_2 && !isReadOnly && payload.byteLength > 0) {
      Y.applyUpdate(doc, payload, binding)
    }
  })

  const unsubBroadcast = Broadcast.subscribeBinary(broadcastKey, (frame) => {
    if (closing || frame.byteLength < 1 + PEER_ID_BYTES) return
    if (equalPeerId(frame, peerId)) return
    const tag = frame[0]
    const payload = frame.subarray(1 + PEER_ID_BYTES)
    if (tag === TAG_SYNC_STEP_1) {
      const diff = Y.encodeStateAsUpdate(doc, payload)
      if (diff.byteLength > 2) void publishReliable(broadcastKey, packPeerFrame(TAG_SYNC_STEP_2, peerId, diff), fail)
      return
    }
    if (tag === TAG_SYNC_STEP_2 && payload.byteLength > 0) {
      Y.applyUpdate(doc, payload, REMOTE_ORIGIN)
    }
  })

  const sendSyncStep1 = () => {
    if (closing || channel.isClosed) return
    sender.send(packFrame(TAG_SYNC_STEP_1, Y.encodeStateVector(doc)))
  }

  async function syncBroadcast() {
    try {
      await unsubBroadcast.opened
    } catch {
      fail()
      return
    }
    if (closing) return
    void publishReliable(broadcastKey, packPeerFrame(TAG_SYNC_STEP_1, peerId, Y.encodeStateVector(doc)), fail)
    const full = Y.encodeStateAsUpdate(doc)
    if (full.byteLength > 2) void publishReliable(broadcastKey, packPeerFrame(TAG_SYNC_STEP_2, peerId, full), fail)
  }

  const onDestroy = () => {
    void close()
  }

  doc.on('update', onUpdate)
  doc.on('destroy', onDestroy)
  channel.onReconnect(sendSyncStep1)
  sendSyncStep1()
  void syncBroadcast()

  const stopListening = () => {
    if (closing) return
    closing = true
    removeBinding(activeDocBindings, doc, binding)
    doc.off('update', onUpdate)
    doc.off('destroy', onDestroy)
    unsubChannel()
    unsubBroadcast()
  }

  const detach = () => {
    stopListening()
    sender.clear()
  }

  channel.onClose(detach)

  async function close() {
    stopListening()
    await sender.flush()
    await channel.close()
  }

  return {
    close,
    abort(abortError: { abortValue: unknown }) {
      detach()
      channel.abort(abortError.abortValue)
    },
  }
}

/** Wires a server `Awareness` to its browser channel and to lossy `Broadcast` keyed by `awareness.doc.guid`. */
function wireServerAwareness(awareness: Awareness, channel: ChannelBase<any, any>) {
  let closing = false
  let destroyed = false
  const binding = {}
  const peerId = randomPeerId()
  const broadcastKey = `yjs:awareness:${awareness.doc.guid}`
  const clientIds = new Set<number>()
  addBinding(activeAwarenessBindings, awareness, binding)

  const sendKnownToBrowser = () => {
    if (closing || channel.isClosed) return
    const known = Array.from(awareness.getStates().keys()).filter((id) => id !== awareness.clientID)
    if (known.length > 0) {
      void sendLossy(channel, packFrame(TAG_AWARENESS, encodeAwarenessUpdate(awareness, known)))
    }
  }

  const publishOwnedStates = () => {
    if (closing || clientIds.size === 0) return
    void publishLossy(
      broadcastKey,
      packPeerFrame(TAG_AWARENESS, peerId, encodeAwarenessUpdate(awareness, Array.from(clientIds))),
    )
  }

  const onAwarenessUpdate = (
    { added, updated, removed }: { added: number[]; updated: number[]; removed: number[] },
    origin: unknown,
  ) => {
    if (closing) return
    const changed = added.concat(updated, removed).filter((id) => id !== awareness.clientID)
    if (changed.length === 0) return
    if (origin === binding) {
      for (const id of added) if (id !== awareness.clientID) clientIds.add(id)
      for (const id of updated) if (id !== awareness.clientID) clientIds.add(id)
      for (const id of removed) clientIds.delete(id)
      void publishLossy(broadcastKey, packPeerFrame(TAG_AWARENESS, peerId, encodeAwarenessUpdate(awareness, changed)))
      return
    }
    if (!channel.isClosed) {
      void sendLossy(channel, packFrame(TAG_AWARENESS, encodeAwarenessUpdate(awareness, changed)))
    }
    if (
      origin !== REMOTE_ORIGIN &&
      origin !== DISCONNECT_ORIGIN &&
      !isBindingOrigin(origin) &&
      isPrimaryBinding(activeAwarenessBindings, awareness, binding)
    ) {
      void publishLossy(broadcastKey, packPeerFrame(TAG_AWARENESS, peerId, encodeAwarenessUpdate(awareness, changed)))
    }
  }

  const unsubChannel = channel.listenBinary((frame) => {
    if (closing || frame.byteLength === 0) return
    const tag = frame[0]
    const payload = frame.subarray(1)
    if (tag === TAG_AWARENESS && payload.byteLength > 0) {
      applyAwarenessUpdate(awareness, payload, binding)
      return
    }
    if (tag === TAG_AWARENESS_QUERY) {
      sendKnownToBrowser()
      void publishLossy(broadcastKey, packPeerFrame(TAG_AWARENESS_QUERY, peerId))
    }
  })

  const unsubBroadcast = Broadcast.subscribeBinary(broadcastKey, (frame) => {
    if (closing || frame.byteLength < 1 + PEER_ID_BYTES) return
    if (equalPeerId(frame, peerId)) return
    const tag = frame[0]
    const payload = frame.subarray(1 + PEER_ID_BYTES)
    if (tag === TAG_AWARENESS && payload.byteLength > 0) {
      applyAwarenessUpdate(awareness, payload, REMOTE_ORIGIN)
      return
    }
    if (tag === TAG_AWARENESS_QUERY) {
      publishOwnedStates()
    }
  })

  async function syncBroadcast() {
    try {
      await unsubBroadcast.opened
    } catch {
      return
    }
    if (closing) return
    void publishLossy(broadcastKey, packPeerFrame(TAG_AWARENESS_QUERY, peerId))
    publishOwnedStates()
  }

  const onDestroy = () => {
    destroyed = true
    void close()
  }

  awareness.on('update', onAwarenessUpdate)
  awareness.on('destroy', onDestroy)
  awareness.doc.on('destroy', onDestroy)
  channel.onReconnect(() => {
    sendKnownToBrowser()
    void publishLossy(broadcastKey, packPeerFrame(TAG_AWARENESS_QUERY, peerId))
  })
  void syncBroadcast()

  const detach = () => {
    if (closing) return
    closing = true
    const remaining = removeBinding(activeAwarenessBindings, awareness, binding)
    awareness.off('update', onAwarenessUpdate)
    awareness.off('destroy', onDestroy)
    awareness.doc.off('destroy', onDestroy)
    unsubChannel()
    unsubBroadcast()
    if (clientIds.size > 0) {
      const ids = Array.from(clientIds)
      clientIds.clear()
      removeAwarenessStates(awareness, ids, DISCONNECT_ORIGIN)
      void publishLossy(broadcastKey, packPeerFrame(TAG_AWARENESS, peerId, encodeAwarenessUpdate(awareness, ids)))
    }
    // Dispose the 3 s check interval once the last binding closes so per-request server isolates don't leak timers.
    if (remaining === 0 && !destroyed) {
      destroyed = true
      awareness.destroy()
    }
  }

  channel.onClose(detach)

  async function close() {
    detach()
    await channel.close()
  }

  return {
    close,
    abort(abortError: { abortValue: unknown }) {
      detach()
      channel.abort(abortError.abortValue)
    },
  }
}

// === Server→client replacers ===

const docReplacer: ReplacerType<DocContract, ServerReplacerContext> = {
  prefix: SERIALIZER_PREFIX_YDOC,
  detect(value): value is Y.Doc {
    return isYDoc(value)
  },
  replace(doc, context) {
    const channel = context.createChannel({ ack: false })
    const isReadOnly = isReadOnlyDoc(doc)
    const initial = Y.encodeStateAsUpdate(doc)
    const metadata: DocMetadata = {
      channelId: channel.id,
      guid: doc.guid,
      docKey: getResponseDocKey(doc, context),
      ...(isReadOnly ? { readOnly: true } : {}),
      ...(initial.byteLength > 2 ? { initialState: toBase64(initial) } : {}),
    }
    const wire = wireServerDoc(doc, channel, isReadOnly)
    return { metadata, close: wire.close, abort: wire.abort }
  },
}

const awarenessReplacer: ReplacerType<AwarenessContract, ServerReplacerContext> = {
  prefix: SERIALIZER_PREFIX_YAWARENESS,
  detect(value): value is Awareness {
    return isAwareness(value)
  },
  replace(awareness, context) {
    const channel = context.createChannel({ ack: false })
    const localState = awareness.getLocalState()
    const metadata: AwarenessMetadata = {
      channelId: channel.id,
      guid: awareness.doc.guid,
      docKey: getResponseDocKey(awareness.doc, context),
      ...(localState !== null ? { localState } : {}),
    }
    const wire = wireServerAwareness(awareness, channel)
    return { metadata, close: wire.close, abort: wire.abort }
  },
}

// === Extension registration ===

const yjsExtension = {
  name: '@telefunc/yjs',
  responseTypes: [awarenessReplacer, docReplacer],
} satisfies TelefuncServerExtension

config.extensions.push(yjsExtension)
