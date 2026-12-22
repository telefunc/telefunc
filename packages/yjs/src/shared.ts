export {
  SERIALIZER_PREFIX_YDOC,
  SERIALIZER_PREFIX_YAWARENESS,
  TAG_SYNC_STEP_1,
  TAG_SYNC_STEP_2,
  TAG_AWARENESS,
  TAG_AWARENESS_QUERY,
  PEER_ID_BYTES,
  getGlobalObject,
  readOnly,
  isReadOnlyDoc,
  isYDoc,
  isAwareness,
  packFrame,
  packPeerFrame,
  equalPeerId,
  randomPeerId,
  toBase64,
  fromBase64,
  createReliableSender,
  sendLossy,
  wireChannelDoc,
  wireChannelAwareness,
}
export type { DocMetadata, AwarenessMetadata, DocContract, AwarenessContract }

import type { ChannelBase, TypeContract } from 'telefunc'
import { isObject } from 'telefunc/__internal'
import * as Y from 'yjs'
import {
  applyAwarenessUpdate,
  encodeAwarenessUpdate,
  removeAwarenessStates,
  type Awareness,
} from 'y-protocols/awareness'

const SERIALIZER_PREFIX_YDOC = '!TelefuncYDoc:'
const SERIALIZER_PREFIX_YAWARENESS = '!TelefuncYAwareness:'

const TAG_SYNC_STEP_1 = 0
const TAG_SYNC_STEP_2 = 1
const TAG_AWARENESS = 2
const TAG_AWARENESS_QUERY = 3
const PEER_ID_BYTES = 16

type DocMetadata = {
  channelId: string
  guid: string
  docKey: string
  readOnly?: true
  initialState?: string
}

type AwarenessMetadata = {
  channelId: string
  guid: string
  docKey: string
  localState?: Record<string, unknown> | null
}

type DocContract = TypeContract<Y.Doc, Y.Doc, DocMetadata>
type AwarenessContract = TypeContract<Awareness, Awareness, AwarenessMetadata>

/** Process-wide registry shared across dual copies of `@telefunc/yjs`. */
function getGlobalObject<T>(key: string, init: () => T): T {
  const sym = Symbol.for(`@telefunc/yjs/${key}`)
  const g = globalThis as Record<symbol, T | undefined>
  let value = g[sym]
  if (value === undefined) {
    value = init()
    g[sym] = value
  }
  return value
}

const readOnlyDocs = getGlobalObject('readOnlyDocs', () => new WeakSet<object>())

/** Marks a `Y.Doc` so remote peers receive updates from it while their own writes are ignored. */
function readOnly<T extends Y.Doc>(doc: T): T {
  readOnlyDocs.add(doc)
  return doc
}

function isReadOnlyDoc(doc: object): boolean {
  return readOnlyDocs.has(doc)
}

// Duck-typed so two copies of `yjs` or `y-protocols` in the same process still match.
function isYDoc(value: unknown): value is Y.Doc {
  return (
    isObject(value) &&
    typeof value.guid === 'string' &&
    typeof value.getMap === 'function' &&
    typeof value.on === 'function' &&
    typeof value.destroy === 'function' &&
    isObject(value.store)
  )
}

function isAwareness(value: unknown): value is Awareness {
  return (
    isObject(value) &&
    isYDoc(value.doc) &&
    typeof value.getStates === 'function' &&
    typeof value.setLocalState === 'function' &&
    isObject(value.meta) &&
    typeof (value.meta as { get?: unknown }).get === 'function'
  )
}

function packFrame(tag: number, payload?: Uint8Array): Uint8Array {
  const size = payload ? 1 + payload.byteLength : 1
  const out = new Uint8Array(size)
  out[0] = tag
  if (payload) out.set(payload, 1)
  return out
}

function packPeerFrame(tag: number, peerId: Uint8Array, payload?: Uint8Array): Uint8Array {
  const size = 1 + PEER_ID_BYTES + (payload ? payload.byteLength : 0)
  const out = new Uint8Array(size)
  out[0] = tag
  out.set(peerId, 1)
  if (payload) out.set(payload, 1 + PEER_ID_BYTES)
  return out
}

function equalPeerId(frame: Uint8Array, peerId: Uint8Array): boolean {
  for (let i = 0; i < PEER_ID_BYTES; i++) {
    if (frame[1 + i] !== peerId[i]) return false
  }
  return true
}

function randomPeerId(): Uint8Array {
  return crypto.getRandomValues(new Uint8Array(PEER_ID_BYTES))
}

function toBase64(bytes: Uint8Array): string {
  let binary = ''
  for (let i = 0; i < bytes.length; i += 0x8000) {
    binary += String.fromCharCode(...bytes.subarray(i, i + 0x8000))
  }
  return btoa(binary)
}

function fromBase64(encoded: string): Uint8Array {
  const binary = atob(encoded)
  const bytes = new Uint8Array(binary.length)
  for (let i = 0; i < binary.length; i++) bytes[i] = binary.charCodeAt(i)
  return bytes
}

/** Serializes reliable binary sends in order; terminates the channel if an open send fails. */
function createReliableSender(channel: ChannelBase<any, any>, onFailure: () => void) {
  const queue: Uint8Array[] = []
  let active: Promise<void> | null = null

  async function drain() {
    try {
      while (!channel.isClosed) {
        const next = queue.shift()
        if (!next) break
        try {
          await channel.sendBinary(next)
        } catch {
          if (!channel.isClosed) onFailure()
          queue.length = 0
          return
        }
      }
    } finally {
      active = null
    }
  }

  return {
    send(frame: Uint8Array) {
      if (channel.isClosed) return
      queue.push(frame)
      if (!active) active = drain()
    },
    async flush() {
      while (active) await active
    },
    clear() {
      queue.length = 0
    },
  }
}

async function sendLossy(channel: ChannelBase<any, any>, frame: Uint8Array): Promise<void> {
  if (channel.isClosed) return
  try {
    await channel.sendBinary(frame, { lossy: true })
  } catch {
    // Lossy presence frames may drop on overflow or close.
  }
}

async function sendOrdered(channel: ChannelBase<any, any>, frame: Uint8Array): Promise<void> {
  if (channel.isClosed) return
  try {
    await channel.sendBinary(frame)
  } catch {
    // Terminal channel close rejects pending sends; detach handles cleanup.
  }
}

/** Wires a client `Y.Doc` to its binary Telefunc channel without strongly rooting the document from transport callbacks. */
function wireChannelDoc(doc: Y.Doc, channel: ChannelBase<any, any>, isReadOnly: boolean) {
  let closing = false
  const inboundOrigin = Symbol('@telefunc/yjs/inbound')
  const docRef = new WeakRef(doc)
  const sender = createReliableSender(channel, () => {
    detach()
    channel.abort()
  })

  const onUpdate = (update: Uint8Array, origin: unknown) => {
    if (closing || isReadOnly || origin === inboundOrigin || channel.isClosed) return
    sender.send(packFrame(TAG_SYNC_STEP_2, update))
  }

  const unsubChannel = channel.listenBinary((frame) => {
    const current = docRef.deref()
    if (closing || !current || frame.byteLength === 0) return
    const tag = frame[0]
    const payload = frame.subarray(1)
    if (tag === TAG_SYNC_STEP_1) {
      if (isReadOnly) return
      const diff = Y.encodeStateAsUpdate(current, payload)
      if (diff.byteLength > 2) sender.send(packFrame(TAG_SYNC_STEP_2, diff))
      return
    }
    if (tag === TAG_SYNC_STEP_2 && payload.byteLength > 0) {
      Y.applyUpdate(current, payload, inboundOrigin)
    }
  })

  const sync = () => {
    const current = docRef.deref()
    if (closing || !current || channel.isClosed) return
    sender.send(packFrame(TAG_SYNC_STEP_1, Y.encodeStateVector(current)))
  }

  const onDestroy = () => {
    void close()
  }

  doc.on('update', onUpdate)
  doc.on('destroy', onDestroy)
  channel.onReconnect(sync)
  sync()

  const stopListening = () => {
    if (closing) return
    closing = true
    const current = docRef.deref()
    if (current) {
      current.off('update', onUpdate)
      current.off('destroy', onDestroy)
    }
    unsubChannel()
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
    onEnd(callback: () => void) {
      channel.onClose(callback)
    },
  }
}

/** Wires a client `Awareness` to its binary Telefunc channel and disposes it on terminal close. */
function wireChannelAwareness(awareness: Awareness, channel: ChannelBase<any, any>) {
  let closing = false
  let disposed = false
  const inboundOrigin = Symbol('@telefunc/yjs/inbound')
  const awarenessRef = new WeakRef(awareness)

  const onAwarenessUpdate = (
    { added, updated, removed }: { added: number[]; updated: number[]; removed: number[] },
    origin: unknown,
  ) => {
    const current = awarenessRef.deref()
    if (closing || !current || origin === inboundOrigin || channel.isClosed) return
    const changed = added.concat(updated, removed)
    if (changed.length === 0) return
    void sendLossy(channel, packFrame(TAG_AWARENESS, encodeAwarenessUpdate(current, changed)))
  }

  const unsubChannel = channel.listenBinary((frame) => {
    const current = awarenessRef.deref()
    if (closing || !current || frame.byteLength === 0) return
    const tag = frame[0]
    const payload = frame.subarray(1)
    if (tag === TAG_AWARENESS && payload.byteLength > 0) {
      applyAwarenessUpdate(current, payload, inboundOrigin)
    }
  })

  const sync = () => {
    const current = awarenessRef.deref()
    if (closing || !current || channel.isClosed) return
    // Send startup/reconnect state and query ordered so the query never overwrites the initial state in the lossy slot.
    if (current.getLocalState() !== null) {
      void sendOrdered(channel, packFrame(TAG_AWARENESS, encodeAwarenessUpdate(current, [current.clientID])))
    }
    void sendOrdered(channel, packFrame(TAG_AWARENESS_QUERY))
  }

  const onDestroy = () => {
    disposed = true
    void close()
  }

  awareness.on('update', onAwarenessUpdate)
  awareness.on('destroy', onDestroy)
  channel.onReconnect(sync)
  sync()

  const detach = () => {
    if (closing) return
    closing = true
    const current = awarenessRef.deref()
    if (current) {
      current.off('update', onAwarenessUpdate)
      current.off('destroy', onDestroy)
    }
    unsubChannel()
    if (!disposed) {
      disposed = true
      current?.destroy()
    }
  }

  channel.onClose(detach)

  async function close() {
    const current = awarenessRef.deref()
    if (!closing && current && !channel.isClosed && current.getLocalState() !== null) {
      removeAwarenessStates(current, [current.clientID], 'local')
    }
    detach()
    await channel.close()
  }

  return {
    close,
    abort(abortError: { abortValue: unknown }) {
      detach()
      channel.abort(abortError.abortValue)
    },
    onEnd(callback: () => void) {
      channel.onClose(callback)
    },
  }
}
