export { HostRun }
export type { RunHost, StopHost }

import { handleCallbackBug, withoutContext } from 'telefunc/__internal'
import { getRoomPlane } from '../../backend/plane.js'
import type { MemberSnapshot } from '../../shared/protocol.js'
import type { LocalParticipant, Room } from '../../types.js'
import { assertIsNotBrowser } from '../../utils/assertIsNotBrowser.js'
import type { RoomHandle } from '../RoomHandle.js'
import { ServerRoom } from '../room.js'
import type { RoomReplica } from '../RoomReplica.js'
import type { ServerLocalParticipant } from '../ServerLocalParticipant.js'
assertIsNotBrowser()

/** What the app's function returns: what stops the run, if anything has to. */
type StopHost = (() => unknown) | void
/** What the app gives `Room.host()`. */
type RunHost = (room: Room, host: LocalParticipant) => StopHost | Promise<StopHost>

/** One run of the room's host on this server, on a room handle of its own: what the app
 *  listens to through it, and whoever it joins, goes with the run. */
class HostRun {
  /** Each write of the run requires it in the store (`store/host.ts`). */
  readonly claim = crypto.randomUUID()
  private readonly app: RunHost
  private readonly room: ServerRoom
  private readonly handle: RoomHandle
  private readonly host: ServerLocalParticipant
  private cleanup: StopHost = undefined
  private hideSign = () => {}
  private _started = false
  private ended = false

  constructor(replica: RoomReplica, app: RunHost) {
    this.app = app
    this.room = replica.handle(this.claim)
    this.handle = ServerRoom.handleOf(this.room)
    this.host = this.handle.holdHost()
  }

  get started(): boolean {
    return this._started
  }

  /** Before it takes the host: the messages to the host arrive here, held until the app
   *  listens, and the other servers see that this one is there. */
  async prepare(): Promise<void> {
    await Promise.all([this.handle.replica.openInbox(this.host.id), this.showSign()])
  }

  private async showSign(): Promise<void> {
    const hide = await getRoomPlane().signs?.show()
    if (hide === undefined) return
    if (this.ended) hide()
    else this.hideSign = hide
  }

  /** Runs the app's function; `saved` is the host as the runs before it left it. */
  async start(saved: MemberSnapshot | undefined): Promise<void> {
    this._started = true
    if (saved !== undefined) this.host._acceptMeta({ seq: saved.metaSeq, meta: saved.meta })
    this.cleanup = await withoutContext(this.app, this.room, this.host)
    // It ended while the app was still starting it.
    if (this.ended) this.stop()
  }

  end(): void {
    if (this.ended) return
    this.ended = true
    this.hideSign()
    this.handle.endJoins()
    this.stop()
  }

  private stop(): void {
    void this.cleanUp()
    this.handle.release()
  }

  private async cleanUp(): Promise<void> {
    const { cleanup } = this
    this.cleanup = undefined
    try {
      if (typeof cleanup === 'function') await withoutContext(cleanup)
    } catch (error) {
      handleCallbackBug(error)
    }
  }
}
