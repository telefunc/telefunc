export { UpgradeStages }
export type { UpgradeStagesOwner }

import {
  UPGRADE_EARLY_BYTES,
  UPGRADE_EARLY_POOL_BYTES,
  UPGRADE_MAX_STAGES,
  UPGRADE_STAGE_TTL_MS,
} from '../../constants.js'
import { assert } from '../../../utils/assert.js'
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

/** A probe WebSocket's stage, from its PREPARE until its barrier commits it. */
type StagedUpgrade = {
  upgradeId: string
  /** The session the upgrade moves onto the probe. */
  sessionId: string
  /** The page's number for the probe, from its PREPARE. */
  attempt: number
  /** What the probe may send before the commit, reserved in the pool for it. */
  earlyBytes: number
  timer: ReturnType<typeof setTimeout>
  phase: 'staged' | 'committing'
}

/** The SSE→WS upgrades staged on probe WebSockets, one per session, at most `UPGRADE_MAX_STAGES`, each with the early
 *  bytes it reserved in a shared pool. A stage ends when its barrier commits it, its TTL passes, a RECONCILE claims its
 *  session, or its probe closes. */
class UpgradeStages {
  private readonly owner: UpgradeStagesOwner
  private readonly byProbe = new Map<Wire, StagedUpgrade>()
  private readonly bySession = new Map<string, Wire>()
  private poolLeft = UPGRADE_EARLY_POOL_BYTES

  constructor({ owner }: UpgradeStagesOptions) {
    this.owner = owner
  }

  get(probe: Wire): Readonly<StagedUpgrade> | undefined {
    return this.byProbe.get(probe)
  }

  /** The probe staged to take over the session `sessionId`. */
  probeFor(sessionId: string): Wire | undefined {
    return this.bySession.get(sessionId)
  }

  /** Stages `probe` for the PREPARE's session and returns the early bytes it reserved, all a stage may have or what the
   *  pool has left; null, staging nothing, where the session's stage is a newer attempt's. A page stages one attempt at
   *  a time, so a newer PREPARE replaces what an earlier attempt left staged. */
  stage(probe: Wire, payload: PreparePayload): number | null {
    const staged = this.bySession.get(payload.sessionId)
    if (staged !== undefined) {
      const replaced = this.byProbe.get(staged)
      assert(replaced)
      assertProtocol(replaced.phase === 'staged', 'session already committing')
      if (payload.attempt <= replaced.attempt) return null
    }
    // The stage this one replaces counts as gone, and is checked before it goes: a PREPARE refused leaves it staged.
    assertProtocol(this.byProbe.size - (staged === undefined ? 0 : 1) < UPGRADE_MAX_STAGES, 'stage count')
    if (staged !== undefined) this.abandon(staged)

    const earlyBytes = Math.min(UPGRADE_EARLY_BYTES, this.poolLeft)
    this.poolLeft -= earlyBytes
    const timer = unrefTimer(setTimeout(() => this.abandon(probe), UPGRADE_STAGE_TTL_MS))
    this.byProbe.set(probe, {
      upgradeId: payload.upgradeId,
      sessionId: payload.sessionId,
      attempt: payload.attempt,
      earlyBytes,
      timer,
      phase: 'staged',
    })
    this.bySession.set(payload.sessionId, probe)
    return earlyBytes
  }

  /** Marks the probe's stage committing: from now on a claim of its session is refused and `abandon` is a no-op. */
  commit(probe: Wire): void {
    const stage = this.byProbe.get(probe)
    assert(stage)
    stage.phase = 'committing'
  }

  /** A RECONCILE claims `sessionId`: the probe staged for it is abandoned. A committing barrier already owns the
   *  session, so a claim on it then is refused rather than allowed to abandon the stage under the commit. */
  claim(sessionId: string): void {
    const staleProbe = this.bySession.get(sessionId)
    if (staleProbe === undefined) return
    assertProtocol(this.byProbe.get(staleProbe)?.phase !== 'committing', 'session claimed mid-commit')
    this.abandon(staleProbe)
  }

  /** Forgets the stage and ends the probe holding it, as a loss: it holds no session. No-op once the stage is
   *  committing. */
  abandon(probe: Wire): void {
    if (this.byProbe.get(probe)?.phase !== 'staged') return
    this.clear(probe)
    this.owner.endFault(probe, { scope: 'loss' })
  }

  /** Forgets the stage and leaves the probe wire alone. */
  clear(probe: Wire): void {
    const stage = this.byProbe.get(probe)
    if (!stage) return
    clearTimeout(stage.timer)
    this.byProbe.delete(probe)
    if (this.bySession.get(stage.sessionId) === probe) this.bySession.delete(stage.sessionId)
    this.poolLeft += stage.earlyBytes
  }
}
