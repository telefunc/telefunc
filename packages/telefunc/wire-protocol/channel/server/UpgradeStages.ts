export { UpgradeStages }
export type { UpgradeStagesOwner }

import {
  UPGRADE_EARLY_BYTES,
  UPGRADE_EARLY_POOL_BYTES,
  UPGRADE_MAX_STAGES,
  UPGRADE_STAGE_TTL_MS,
} from '../../constants.js'
import { createDeferred } from '../../../utils/createDeferred.js'
import { unrefTimer } from '../../../utils/unrefTimer.js'
import { assertProtocol } from '../../wire/protocolViolation.js'
import type { PreparePayload } from '../../wire/payloads.js'
import type { Fault, Wire } from './ChannelMux.js'

/** The mux, which ends a probe whose stage is abandoned. */
interface UpgradeStagesOwner {
  endFault(wire: Wire, fault: Fault): void
}

type UpgradeStagesOptions = {
  owner: UpgradeStagesOwner
}

/** A probe WebSocket's stage, from its PREPARE until the BARRIER of its session's wire commits it. */
type Stage = {
  probe: Wire
  /** The session the upgrade moves onto the probe. */
  sessionId: string
  /** The page's number for the probe, from its PREPARE. */
  attempt: number
  /** What the probe may send before the commit, reserved in the pool for it. */
  earlyBytes: number
  /** What of `earlyBytes` the probe has yet to send. */
  earlyLeft: number
  /** Settles as the stage ends: the probe's receive chain, which holds what it sent early, goes on behind it. */
  ended: Promise<void>
  end: () => void
  timer: ReturnType<typeof setTimeout>
}

/** The SSE→WS upgrades staged on probe WebSockets, one per session, at most `UPGRADE_MAX_STAGES`, each with the early
 *  bytes it reserved in a shared pool. A stage ends when its session's BARRIER takes it, its TTL passes, a RECONCILE
 *  claims its session, the wire that holds its session closes, or its probe closes. */
class UpgradeStages {
  private readonly owner: UpgradeStagesOwner
  private readonly byProbe = new Map<Wire, Stage>()
  private readonly bySession = new Map<string, Stage>()
  private poolLeft = UPGRADE_EARLY_POOL_BYTES

  constructor({ owner }: UpgradeStagesOptions) {
    this.owner = owner
  }

  of(probe: Wire): Stage | undefined {
    return this.byProbe.get(probe)
  }

  /** Stages `probe` for the PREPARE's session, with the early bytes it reserved: all a stage may have, or what the pool
   *  has left. Null, staging nothing, where the session's stage is an attempt as new or newer. A page stages one attempt
   *  at a time, so a newer PREPARE replaces what an earlier attempt left staged. */
  stage(probe: Wire, { sessionId, attempt }: PreparePayload): Stage | null {
    assertProtocol(!this.byProbe.has(probe), 'PREPARE on an already-staged probe')
    const staged = this.bySession.get(sessionId)
    if (staged !== undefined && attempt <= staged.attempt) return null
    // The stage this one replaces counts as gone, and is checked before it goes: a PREPARE refused leaves it staged.
    assertProtocol(this.byProbe.size - (staged === undefined ? 0 : 1) < UPGRADE_MAX_STAGES, 'stage count')
    if (staged !== undefined) this.abandon(sessionId)

    const earlyBytes = Math.min(UPGRADE_EARLY_BYTES, this.poolLeft)
    this.poolLeft -= earlyBytes
    const { promise: ended, resolve: end } = createDeferred<void>()
    const timer = unrefTimer(setTimeout(() => this.abandon(sessionId), UPGRADE_STAGE_TTL_MS))
    const stage: Stage = { probe, sessionId, attempt, earlyBytes, earlyLeft: earlyBytes, ended, end, timer }
    this.byProbe.set(probe, stage)
    this.bySession.set(sessionId, stage)
    return stage
  }

  /** The BARRIER of the session's wire: the stage of its `attempt` ends, for its commit; null where there is none. */
  take(sessionId: string, attempt: number): Stage | null {
    const stage = this.bySession.get(sessionId)
    if (stage === undefined || stage.attempt !== attempt) return null
    this.remove(stage)
    return stage
  }

  /** The session's stage ends, and its probe as a loss, as it holds no session: a RECONCILE claimed the session, the
   *  wire that holds it closed, or its TTL passed. */
  abandon(sessionId: string): void {
    const stage = this.bySession.get(sessionId)
    if (stage === undefined) return
    this.remove(stage)
    this.owner.endFault(stage.probe, { scope: 'loss' })
  }

  /** The probe closed: its stage ends. */
  drop(probe: Wire): void {
    const stage = this.byProbe.get(probe)
    if (stage !== undefined) this.remove(stage)
  }

  private remove(stage: Stage): void {
    clearTimeout(stage.timer)
    this.byProbe.delete(stage.probe)
    this.bySession.delete(stage.sessionId)
    this.poolLeft += stage.earlyBytes
    stage.end()
  }
}
