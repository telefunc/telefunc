export { TransportBroadcastDriver }
export type { BroadcastTransport }

import { isOrdering } from './driverOrdering.js'
import {
  DriverAttempt,
  type BackendReceiver,
  type BroadcastDriver,
  type BroadcastPayload,
  type BroadcastRoute,
  type PublishResult,
} from './driver.js'
import { assertUsage } from '../../utils/assert.js'
import { isPromise } from '../../utils/isPromise.js'
import { stopLogged } from './stopLogged.js'

/** `seq` is a positive safe integer, one more than the key's last message. Use separate keys for text and
 *  binary messages because each listener checks for gaps. `timestamp` is a non-negative safe integer. */
type TransportReceipt = { seq: number; timestamp: number }

type BroadcastTransport = {
  send(key: string, payload: string): TransportReceipt | Promise<TransportReceipt>
  listen(key: string, onMessage: (payload: string, info: TransportReceipt) => void): BroadcastUnsubscribe
  sendBinary(key: string, payload: Uint8Array): TransportReceipt | Promise<TransportReceipt>
  listenBinary(key: string, onMessage: (payload: Uint8Array, info: TransportReceipt) => void): BroadcastUnsubscribe
}

/** What stops a listener: the function, where the listener receives what any server
 *  publishes from the moment `listen()` returns; with `opened`, where the broker confirms
 *  the listener later: it resolves once the listener receives what any server publishes
 *  to the key, and rejects where the broker refuses it. Once the listener receives, the
 *  transport keeps it receiving across its reconnects: it has no way to end it. Telefunc
 *  calls `unsubscribe()` once for every `listen()` that returned, also where its `opened`
 *  rejected. It waits on nothing `unsubscribe()` returns and logs what it throws or what
 *  a promise it returns rejects with; it may call `listen()` for the key again meanwhile.
 *  With `telefunc/cloudflare` it is called on the Durable Object that holds the
 *  subscription: a cleanup that must go on after that object's handler returns passes its
 *  promise to `waitUntil()` from `cloudflare:workers`. A `listen()` that throws returns
 *  nothing to call, so it releases what it took before it throws. */
type BroadcastUnsubscribe = (() => void) | { unsubscribe: () => void; opened: Promise<void> }

/** Broadcast on the app's `config.broadcast.transport`. */
class TransportBroadcastDriver implements BroadcastDriver {
  private readonly transport: BroadcastTransport

  constructor(transport: BroadcastTransport) {
    this.transport = transport
  }

  publish(route: BroadcastRoute, payload: BroadcastPayload): PublishResult | Promise<PublishResult> {
    let result: PublishResult | Promise<PublishResult>
    if (typeof payload === 'string') result = this.transport.send(route.key, payload)
    else result = this.transport.sendBinary(route.key, payload)
    if (!isPromise(result)) return checkOrdering(result)
    return result.then(checkOrdering)
  }

  subscribe(route: BroadcastRoute, receiver: BackendReceiver): DriverAttempt {
    let attempt: ListenAttempt | undefined
    let last: TransportReceipt | undefined
    const deliver = (payload: BroadcastPayload, info: TransportReceipt) => {
      const ordering = checkOrdering(info)
      if (last && !follows(ordering, last)) attempt?.missed()
      // A copy, as the receipt keeps its message's encoded frame alive.
      last = { seq: ordering.seq, timestamp: ordering.timestamp }
      receiver.deliver(payload, ordering)
    }
    let listening: BroadcastUnsubscribe
    try {
      if (route.kind === 'text') listening = this.transport.listen(route.key, deliver)
      else listening = this.transport.listenBinary(route.key, deliver)
    } catch (err) {
      throw refusal(err)
    }
    attempt = new ListenAttempt(listening)
    return attempt
  }
}

/** Ready once the transport's listener is: at once where `listen()` returned the function
 *  that stops it, else once its `opened` resolves; closed with the broker's refusal where
 *  that rejects, and the listener stopped. */
class ListenAttempt extends DriverAttempt {
  private readonly listening: BroadcastUnsubscribe
  /** What `confirm()` settles, until it is unsubscribed: a broker may keep
   *  `opened` pending for good, and the wait then holds none of the attempt. */
  private readonly confirming: Confirming = { attempt: null }

  constructor(listening: BroadcastUnsubscribe) {
    super()
    this.listening = listening
    if (typeof listening === 'function') {
      this.transition('ready')
      return
    }
    this.confirming.attempt = this
    void ListenAttempt.confirm(listening.opened, this.confirming)
  }

  /** Static, as a method's wait would hold its attempt. */
  private static async confirm(opened: Promise<void>, confirming: Confirming): Promise<void> {
    try {
      await opened
    } catch (err) {
      confirming.attempt?.refused(err)
      return
    }
    confirming.attempt?.transition('ready')
  }

  /** `lost` tells its consumers they may have missed messages. */
  missed(): void {
    if (this.state() !== 'ready') return
    this.transition('lost')
    this.transition('ready')
  }

  unsubscribe(): Promise<void> {
    this.confirming.attempt = null
    this.transition('closed')
    this.stop()
    return Promise.resolve()
  }

  private refused(err: unknown): void {
    this.confirming.attempt = null
    this.transition('closed', refusal(err))
    this.stop()
  }

  /** As the method it is, where `listen()` returned an object. */
  private stop(): void {
    const listening = this.listening
    if (typeof listening === 'function') stopLogged(listening)
    else stopLogged(() => listening.unsubscribe())
  }
}

type Confirming = { attempt: ListenAttempt | null }

/** What the broker refused a listener with: a close without a reason is a backend's on
 *  purpose, which isn't reported, while a refusal always is. */
function refusal(err: unknown): unknown {
  return err ?? new Error('config.broadcast.transport refused the listener with no error')
}

/** Whether `next` is the message after `last`, or `last` again: otherwise the broker may have dropped some. */
function follows(next: TransportReceipt, last: TransportReceipt): boolean {
  if (next.seq === last.seq) return next.timestamp === last.timestamp
  return next.seq === last.seq + 1
}

function checkOrdering<Receipt extends TransportReceipt>(ordering: Receipt): Receipt {
  assertUsage(
    isOrdering(ordering),
    `config.broadcast.transport returned { seq: ${ordering.seq}, timestamp: ${ordering.timestamp} }: seq must be a ` +
      `positive safe integer and timestamp a non-negative safe integer.`,
  )
  return ordering
}
