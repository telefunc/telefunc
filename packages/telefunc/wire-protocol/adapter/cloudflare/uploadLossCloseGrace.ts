export { uploadLossCloseGrace }

import type { Peer } from 'crossws'
import { unrefTimer } from '../../../utils/unrefTimer.js'
import { getChannelMux, type SessionHold } from '../../channel/server/ChannelMux.js'
import { UPLOAD_LOSS_CLOSE_GRACE_MS, WS_CLOSE_PAGE_LEFT } from '../../constants.js'

/** A departing page can lose its upload before its WebSocket close arrives. Give that close time to end the session. */
function uploadLossCloseGrace(): {
  onUploadLoss(peer: Peer, held: SessionHold | null, terminate: (peer: Peer) => void): void
  onClose(peer: Peer, details: { code?: number; wasClean?: boolean }): boolean
} {
  // A Durable Object can be evicted before its timer runs. The isolate must not keep its peer alive.
  const pending = new WeakMap<Peer, { held: SessionHold; timer: ReturnType<typeof setTimeout>; deadlineAt: number }>()
  return {
    onUploadLoss(peer, held, terminate) {
      if (held === null) return terminate(peer)
      const graceMs = Math.min(UPLOAD_LOSS_CLOSE_GRACE_MS, getChannelMux().reconnectTimeout)
      const deadlineAt = performance.now() + graceMs
      const timer = unrefTimer(
        setTimeout(() => {
          pending.delete(peer)
          terminate(peer)
        }, graceMs),
      )
      pending.set(peer, { held, timer, deadlineAt })
    },
    onClose(peer, details) {
      const deferred = pending.get(peer)
      if (deferred === undefined) return false
      const pageLeft = details.code === WS_CLOSE_PAGE_LEFT
      // The adapter can report a socket error as an unclean close before the actual close event.
      if (pageLeft || details.wasClean === true) {
        clearTimeout(deferred.timer)
        pending.delete(peer)
        if (pageLeft && performance.now() < deferred.deadlineAt) getChannelMux().endSession(deferred.held)
      }
      return true
    },
  }
}
