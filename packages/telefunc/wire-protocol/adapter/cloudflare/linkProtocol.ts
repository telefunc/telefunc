export type {
  Answers,
  BroadcastDelivery,
  BroadcastForwardRequest,
  BroadcastPublishRequest,
  DeliveryLoss,
  ForwardLoss,
  Frame,
  LinkStub,
  PublishAnswer,
  TakeAnswer,
  TelefuncBroadcastStub,
  TelefuncExtensionStub,
}

import type { BroadcastPayload, BroadcastRoute, PublishResult } from '../../backend/driver.js'
import type { OrderingInfo } from '../../backend/driverOrdering.js'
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
  publish: PublishAnswer
  forward: ForwardLoss | null
  deliver: number
}

/** How the peer answered one frame of a take: with what it returned, or with what it threw. */
type TakeAnswer = { ok: true; value: unknown } | { ok: false; error: CarriedError }

type BroadcastPublishRequest = {
  key: string
  kind: BroadcastRoute['kind']
  payload: BroadcastPayload
}

/** A sequenced payload for the subscribers of `routes` on each member DO it reaches.
 *  `owed`: its sender awaits every receiver, so a member DO that has none for a route it
 *  wasn't released from counts it lost. `lossy`: waiting ones of its first route can
 *  coalesce. */
type BroadcastDelivery = {
  routes: BroadcastRoute[]
  payload: BroadcastPayload
  info: OrderingInfo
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
/** What a bucket relay lost of a forward: how many member DOs failed to take it, with the
 *  routes an owed one had no receiver for, and why: the first failure's error, else what
 *  had no receiver. */
type ForwardLoss = { lost: number; reason: CarriedError }
/** What a delivery lost, of its `total` member DOs, by the time it is answered to its sender. */
type DeliveryLoss = ForwardLoss & { total: number }
/** A key's authority's answer to a publish: its `seq`, or what its delivery lost, which
 *  `publish()` rejects with. */
type PublishAnswer = { kind: 'published'; info: PublishResult } | ({ kind: 'lost' } & DeliveryLoss)
