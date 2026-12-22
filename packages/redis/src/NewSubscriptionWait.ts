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
type Wait = {
  readonly ready: Promise<void>
  readonly refused: Map<string, unknown>
  readonly passed: Set<string>
  sends: number
  open: boolean
}

/** How many sends of one budget wait, and the ledger's holder for their bytes. */
type WaitingBudget = { sends: number; readonly memory: QueueMemory }

/** A send's place in its queue's wait: `run(send)` sends its own copy of
 *  the payload in its turn. */
type WaitingSend<Payload> = { run<Result>(send: (payload: Payload) => Promise<Result>): Promise<Result> }

type NewSubscriptionWaitOptions = { subscriptions: RedisSubscriptions }

type WhenReadyOptions = {
  channels: readonly string[]
  passed: ReadonlySet<string>
  behind: Wait | undefined
  refuse: (channel: string, refusal: unknown) => void
  close: () => void
}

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
  private readonly subscriptions: RedisSubscriptions
  private readonly waitsByQueue = new Map<string, Wait>()
  private readonly budgetsByKey = new Map<string, WaitingBudget>()

  constructor({ subscriptions }: NewSubscriptionWaitOptions) {
    this.subscriptions = subscriptions
  }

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
    if (current === undefined && this.subscriptions.establishingOn(channels).length === 0) {
      return null
    }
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
    // Made before `whenReady()` runs, which closes it at once when none of
    // ours on `channels` is new.
    const state = {
      refused: new Map<string, unknown>(),
      passed: new Set<string>(),
      sends: 0,
      open: true,
    }
    const close = () => {
      state.open = false
    }
    const refuse = (channel: string, refusal: unknown) => {
      state.refused.set(channel, refusal)
      close()
    }
    const ready = this.whenReady({ channels, passed: state.passed, behind, refuse, close })
    return Object.assign(state, { ready })
  }

  /** Once ours on `channels` were ready once, or past SEND_WAIT_MS, where ours on the
   *  `passed` channels may have missed the sends; and not before the wait it
   *  replaces, so a queue's sends go in order. */
  private async whenReady(options: WhenReadyOptions): Promise<void> {
    const { passed, behind, close } = options
    await raceTimeout(this.readyOn(options), SEND_WAIT_MS, () => {
      // Closed before telling: a send made now waits anew rather than miss its report.
      close()
      this.subscriptions.passedBySends([...passed])
    })
    await behind?.ready
  }

  /** Once each of ours on `channels` that is new, including ones made meanwhile, was
   *  ready once, ended or was refused. The check that finds none closes the wait, as a
   *  later subscription of ours would miss its sends. */
  private async readyOn({ channels, refuse, close }: WhenReadyOptions): Promise<void> {
    for (;;) {
      const pending: Promise<void>[] = []
      for (const channel of channels) {
        for (const firstReady of this.subscriptions.establishingOn([channel])) {
          pending.push(firstReady.catch((refusal: unknown) => refuse(channel, refusal)))
        }
      }
      if (pending.length === 0) {
        close()
        return
      }
      await Promise.all(pending)
    }
  }
}
