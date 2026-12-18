export { roomMessages }

import { stringify } from '@brillout/json-serializer/stringify'
import { ChannelOverflowError } from 'telefunc/client'
import {
  untether,
  createDeferred,
  type ChannelPublishInfo,
  Fifo,
  PUBLISH_HOLD_BYTES,
  type QueueMemory,
  utf8ByteLength,
} from 'telefunc/__internal'
import type { BinaryFrameInfo, RoomMessage, Sender } from '../types.js'
import { senderSnapshot } from './arguments.js'
import { assert } from '../utils/assert.js'

type Source = {
  subscribe(
    callback: (data: unknown, info: ChannelPublishInfo & { from: Sender | null }) => void,
    options: { signal: AbortSignal },
  ): () => void
  subscribeBinary(
    callback: (data: Uint8Array, info: ChannelPublishInfo & BinaryFrameInfo & { from: Sender }) => void,
    options: { signal: AbortSignal },
  ): () => void
  onClose(callback: () => void, options: { signal: AbortSignal }): () => void
}

const abandonedQueueMemory = new FinalizationRegistry<QueueMemory>((memory) => memory.release())

function roomMessages(source: Source, signal?: AbortSignal, memory?: QueueMemory): AsyncIterableIterator<RoomMessage> {
  const lifetime = new AbortController()
  const queue = new MessageQueue(memory)
  let wake: (() => void) | undefined
  let end: { error: unknown } | null | undefined
  const iterator = iterate()
  const returnTo = iterator.return.bind(iterator)
  const throwInto = iterator.throw.bind(iterator)

  // A generator queues return()/throw() behind a pending next(). Wake that read so cancellation can reach it.
  iterator.return = (value) => {
    cancel()
    return returnTo(value)
  }
  iterator.throw = (error) => {
    cancel()
    return throwInto(error)
  }
  return iterator

  function cancel(): void {
    finish(null)
    queue.clear()
    releaseMemory()
  }

  function releaseMemory(): void {
    abandonedQueueMemory.unregister(iterator)
    memory?.release()
  }

  function abort(): void {
    finish({ error: signal?.reason })
  }

  function finish(outcome: { error: unknown } | null): void {
    if (end !== undefined && (end !== null || outcome === null)) return
    end = outcome
    signal?.removeEventListener('abort', abort)
    untether(iterator)
    lifetime.abort()
    if (outcome !== null) queue.clear()
    if (queue.empty) releaseMemory()
    else if (memory !== undefined) abandonedQueueMemory.register(iterator, memory, iterator)
    wake?.()
  }

  function receive(message: RoomMessage, payloadBytes: number): void {
    if (end !== undefined) return
    if (!queue.push(message, payloadBytes)) {
      finish({ error: new ChannelOverflowError('Room message iterator buffer overflow') })
    } else {
      wake?.()
    }
  }

  async function* iterate(): AsyncGenerator<RoomMessage, void> {
    if (signal?.aborted) throw signal.reason
    signal?.addEventListener('abort', abort, { once: true })
    const options = { signal: lifetime.signal }
    try {
      source.onClose(() => finish(null), options)
      source.subscribe((data, info) => receive({ type: 'text', data, info }, utf8ByteLength(stringify(data))), options)
      source.subscribeBinary(
        (data, info) =>
          receive(
            { type: 'binary', data, info },
            data.byteLength + (info.meta ? utf8ByteLength(stringify(info.meta)) : 0),
          ),
        options,
      )
      while (true) {
        if (end) throw end.error
        const message = queue.shift()
        if (message) {
          if (end === null && queue.empty) releaseMemory()
          yield message
        } else if (end === null) return
        else {
          const changed = createDeferred<void>()
          wake = changed.resolve
          await changed.promise
          wake = undefined
        }
      }
    } finally {
      cancel()
    }
  }
}

/**
 * The messages `messages()` holds, within `PUBLISH_HOLD_BYTES`. A message keeps its sender as the listeners got it when
 * it arrived (a live participant's meta changes, and the participant outlives its membership): a snapshot of the id,
 * the identity and the meta object the sender had then, frozen down to its plain objects and arrays, and read-only
 * beyond them. A sender's messages share one snapshot until its meta changes; the server's have none. The bytes count
 * each message's payload, and each snapshot once while any queued message holds it.
 */
class MessageQueue {
  /** Each queued message, with its bytes besides its sender. */
  private queue = new Fifo<{ message: RoomMessage; size: number }>()
  private bytes = 0
  /** How many queued messages hold each snapshot. */
  private holders = new Map<Sender, number>()
  /** Each live sender's last snapshot, and each snapshot's bytes. */
  private readonly snapshots = new WeakMap<Sender, Sender>()
  private readonly snapshotBytes = new WeakMap<Sender, number>()

  constructor(private readonly memory: QueueMemory | undefined) {}

  get empty(): boolean {
    return this.bytes === 0
  }

  /** Queues `message`, its sender as it is now, unless its bytes would pass the limit; then it queues nothing. */
  push(message: RoomMessage, payloadBytes: number): boolean {
    const sender = message.info.from
    const from = sender && this.snapshotOf(sender)
    const size = payloadBytes + 64
    const added = size + (from !== null && !this.holders.has(from) ? this.sizeOf(from) : 0)
    if (this.bytes + added > PUBLISH_HOLD_BYTES || this.memory?.tryHold(added) === false) return false
    this.bytes += added
    if (from !== null) {
      this.holders.set(from, (this.holders.get(from) ?? 0) + 1)
      // The listener's `info` is its own.
      message.info.from = from
    }
    this.queue.push({ message, size })
    return true
  }

  shift(): RoomMessage | undefined {
    const entry = this.queue.shift()
    if (entry === undefined) return undefined
    const { message, size } = entry
    this.letGo(size)
    if (message.info.from !== null) this.release(message.info.from)
    return message
  }

  /** A queued message holding `from` left the queue. */
  private release(from: Sender): void {
    const held = this.holders.get(from)
    assert(held !== undefined)
    const holders = held - 1
    if (holders > 0) {
      this.holders.set(from, holders)
    } else {
      this.holders.delete(from)
      this.letGo(this.sizeOf(from))
    }
  }

  private letGo(size: number): void {
    this.bytes -= size
    this.memory?.letGo(size)
  }

  clear(): void {
    this.memory?.letGo(this.bytes)
    this.queue = new Fifo()
    this.holders = new Map()
    this.bytes = 0
  }

  private snapshotOf(from: Sender): Sender {
    const known = this.snapshots.get(from)
    if (known?.meta === from.meta) return known
    const snapshot = senderSnapshot(from.id, from.meta, from.identity)
    this.snapshots.set(from, snapshot)
    return snapshot
  }

  private sizeOf(sender: Sender): number {
    let size = this.snapshotBytes.get(sender)
    if (size === undefined) {
      size = utf8ByteLength(sender.id) + utf8ByteLength(sender.identity ?? '') + utf8ByteLength(stringify(sender.meta))
      this.snapshotBytes.set(sender, size)
    }
    return size
  }
}
