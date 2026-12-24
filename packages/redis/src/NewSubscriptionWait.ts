export { NewSubscriptionWait }
export type { WaitRule }

import { ChannelOverflowError, heldFrameBytes, MemoryAccount, raceTimeout, type QueueMemory } from 'telefunc/__internal'
import type { RedisSubscriptions } from './RedisSubscriptions.js'

/** How long a send waits for our own new subscriptions on its channels. */
const SEND_WAIT_MS = 60_000

/** A send waits while one of our subscriptions on `channels` is new, behind the waiting
 *  sends of its `queue` (what one seq counts), and fails where Redis refuses one on
 *  `failsOn`. Its bytes count against `budget`, on the server's memory ledger. */
type WaitRule = {
  queue: string
  channels: readonly string[]
  failsOn: readonly string[]
  budget: string
}

/** The sends of one queue, waiting for our new subscriptions on their channels; `refused`
 *  holds Redis's refusal of each channel it refused meanwhile, and `passed` the channels
 *  its sends deliver on (their `failsOn`). It takes sends while `open`: until its last
 *  check finds none of ours new, it times out or Redis refuses one. */
type SendBatch = {
  readonly channels: readonly string[]
  readonly refused: Map<string, unknown>
  readonly passed: Set<string>
  sends: number
  open: boolean
}

type Wait = SendBatch & { readonly ready: Promise<void> }

/** How many sends of one budget wait, and the ledger's holder for their bytes. */
type WaitingBudget = { sends: number; readonly memory: QueueMemory }

/** A send's place in its queue's wait: `run(send)` sends its own copy of
 *  the payload in its turn. */
type WaitingSend<Payload> = { run<Result>(send: (payload: Payload) => Promise<Result>): Promise<Result> }

/**
 * Our PUBLISH and COMMIT go out on the command connection, so one can reach Redis
 * before the SUBSCRIBE our subscriber connection sent first, and our new subscription
 * would miss it. So a send waits, in its queue's order and at most SEND_WAIT_MS, until
 * our new subscriptions on its channels were ready once; past that it goes, and they
 * report they may have missed it. Where Redis refuses one, the send fails with that
 * refusal. Waiting bytes count against `config.channel.maxMemory`, though a send
 * waiting alone waits whatever its size.
 */
class NewSubscriptionWait {
  private readonly waitsByQueue = new Map<string, Wait>()
  private readonly budgetsByKey = new Map<string, WaitingBudget>()

  constructor(private readonly subscriptions: RedisSubscriptions) {}

  /** False on the fast path, read before a send builds anything: none of
   *  ours is new and no send waits. */
  get sendsMayWait(): boolean {
    return this.subscriptions.establishing || this.waitsByQueue.size > 0
  }

  /** A send's turn, with its own copy of `payload`: the caller reuses its bytes. Null
   *  when it has nothing to wait for. Throws `ChannelOverflowError` when others wait and
   *  the server's memory ledger doesn't admit it. */
  waitTurn(rule: WaitRule, payload: Uint8Array): WaitingSend<Uint8Array> | null
  waitTurn(rule: WaitRule, payload: string | Uint8Array): WaitingSend<string | Uint8Array> | null
  waitTurn(rule: WaitRule, payload: string | Uint8Array): WaitingSend<string | Uint8Array> | null {
    const { queue, channels, failsOn, budget } = rule
    const current = this.waitsByQueue.get(queue)
    const isNew = (channel: string) => this.subscriptions.establishingOn(channel).length > 0
    if (current === undefined && !channels.some(isNew)) return null
    // Copied before the send takes a place in the wait: a payload it can't copy
    // (a detached buffer) throws with none.
    let owned: string | Uint8Array
    let byteLength: number
    if (typeof payload === 'string') {
      owned = payload
      byteLength = Buffer.byteLength(payload, 'utf8')
    } else {
      owned = new Uint8Array(payload)
      byteLength = owned.byteLength
    }
    const bytes = heldFrameBytes(byteLength)
    const others = this.budgetsByKey.get(budget)
    const waiting = others ?? { sends: 0, memory: new MemoryAccount() }
    // The first waiting send goes whatever the ledger says, charged only where it admits it.
    let charged = 0
    if (waiting.memory.tryHold(bytes)) charged = bytes
    if (charged === 0 && others !== undefined) {
      throw new ChannelOverflowError(
        "Publish rejected: the publishes waiting for this server's new Redis subscription would pass the most it holds for one channel, or config.channel.maxMemory; await each publish",
      )
    }
    // Behind a closed wait, a send opens a new one: it checks our subscriptions made since.
    let wait: Wait
    if (current?.open) wait = current
    else wait = this.openWait(channels, current)
    this.waitsByQueue.set(queue, wait)
    for (const channel of failsOn) wait.passed.add(channel)
    wait.sends++
    waiting.sends++
    this.budgetsByKey.set(budget, waiting)
    return {
      run: async (send) => {
        try {
          await wait.ready
          // A send that Redis refused one of its `failsOn` for counts as gone.
          const refusedOn = failsOn.find((channel) => wait.refused.has(channel))
          if (refusedOn !== undefined) throw wait.refused.get(refusedOn)
          return await send(owned)
        } finally {
          // The last send of its wait, and of its budget, unmaps each.
          wait.sends--
          if (wait.sends === 0 && this.waitsByQueue.get(queue) === wait) {
            this.waitsByQueue.delete(queue)
          }
          waiting.memory.letGo(charged)
          waiting.sends--
          if (waiting.sends === 0) this.budgetsByKey.delete(budget)
        }
      },
    }
  }

  /** A wait for our new subscriptions on `channels`, including ones made meanwhile,
   *  behind the queue's wait it replaces. Where Redis refuses one, it closes at once. */
  private openWait(channels: readonly string[], behind: Wait | undefined): Wait {
    const batch: SendBatch = {
      channels,
      refused: new Map(),
      passed: new Set(),
      sends: 0,
      open: true,
    }
    return Object.assign(batch, { ready: this.whenReady(batch, behind) })
  }

  /** Once ours on the batch's `channels` were ready once, or past SEND_WAIT_MS, where ours
   *  on its `passed` channels may have missed the sends; and not before the wait it
   *  replaces, so a queue's sends go in order. */
  private async whenReady(batch: SendBatch, behind: Wait | undefined): Promise<void> {
    await raceTimeout(this.readyOn(batch), SEND_WAIT_MS, () => {
      // Closed before telling: a send made now waits anew rather than miss its report.
      batch.open = false
      this.subscriptions.passedBySends(batch.passed)
    })
    await behind?.ready
  }

  /** Once each of ours on the batch's `channels` that is new, including ones made
   *  meanwhile, was ready once, ended or was refused. The check that finds none closes the
   *  batch, as a later subscription of ours would miss its sends. */
  private async readyOn(batch: SendBatch): Promise<void> {
    for (;;) {
      const pending: Promise<void>[] = []
      for (const channel of batch.channels) {
        const refuse = (refusal: unknown) => {
          batch.open = false
          batch.refused.set(channel, refusal)
        }
        for (const ready of this.subscriptions.establishingOn(channel)) pending.push(ready.catch(refuse))
      }
      if (pending.length === 0) {
        batch.open = false
        return
      }
      await Promise.all(pending)
    }
  }
}
