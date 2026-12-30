export type {
  Answers,
  BroadcastDelivery,
  BroadcastForwardRequest,
  BroadcastPublishRequest,
  DeliveryLoss,
  ForwardLoss,
  Frame,
  LinkStub,
  TakeAnswer,
  TelefuncBroadcastStub,
  TelefuncExtensionStub,
}

import type { BroadcastPayload, BroadcastRoute, PublishResult } from '../../backend/driver.js'
import type { OrderingInfo } from '../../backend/driverOrdering.js'
import type { MessageId } from '../../backend/HeardSenders.js'
import type { Place } from './KeptMessages.js'
import type { CarriedError } from './transientRetry.js'

// What Telefunc Durable Objects send each other. The types name no Cloudflare global, so
// that telefunc/__internal type-checks without @cloudflare/workers-types.

/** The methods of a Telefunc Durable Object that extensions call. */
type TelefuncExtensionStub = {
  /** Calls `method` of the extension's `durableObject` on this Durable Object, which then
   *  belongs to that extension. */
  telefuncDurableObjectCall(name: string, method: string, args: unknown[]): Promise<unknown>
}

type TelefuncBroadcastStub = TelefuncExtensionStub & { telefuncLink(): LinkStub }

type LinkStub = {
  /** Receives `frames` in order, and answers each once all are answered. */
  take(frames: Frame[]): Promise<TakeAnswer[]>
  [Symbol.dispose](): void
}

type Frame =
  | { kind: 'publish'; request: BroadcastPublishRequest }
  | BroadcastForwardRequest
  | { kind: 'deliver'; delivery: BroadcastDelivery }
  | { kind: 'call'; extension: string; method: string; args: unknown[] }

/** What the peer answers to each kind of data frame. */
type Answers = {
  publish: PublishResult
  forward: ForwardLoss | null
  deliver: number
}

/** How the peer answered one frame of a take: with what it returned, or with what it threw. */
type TakeAnswer = { ok: true; value: unknown } | { ok: false; error: CarriedError }

/** `id`: of a reliable one, which is sent again where no answer came. */
type BroadcastPublishRequest = BroadcastRoute & { payload: BroadcastPayload; id?: MessageId }

/** A sequenced payload for the subscribers of `routes` on each member DO it reaches.
 *  `owed`: its sender awaits every receiver, so a member DO that has none for a route it
 *  wasn't released from counts it lost. `lossy`: waiting ones of its first route can
 *  coalesce. `place`: where its sender keeps it, for the servers that miss it. */
type BroadcastDelivery = {
  routes: BroadcastRoute[]
  payload: BroadcastPayload
  info: OrderingInfo
  id?: MessageId
  place?: Place
  /** With `place`, by route, the number of the kept message before it there (`Place.at`),
   *  0 where none went out since a server took it: who doesn't have that one missed it. */
  before?: number[]
  owed?: true
  lossy?: true
}

/** A delivery to a bucket's member DOs by id. With `settled`, the relay answers once the
 *  member calls settle. */
type BroadcastForwardRequest = {
  kind: 'forward'
  delivery: BroadcastDelivery
  members: string[]
  settled?: true
}
/** Count failed member calls and missing owed routes, retaining one cause. `failed`: the
 *  member DOs whose call failed. */
type ForwardLoss = { lost: number; reason: CarriedError; failed: string[] }
/** What a delivery lost, of its `total` member DOs, by the time it is answered to its sender. */
type DeliveryLoss = ForwardLoss & { total: number }
