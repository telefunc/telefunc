export { cloudflareSession, currentBroadcastMember }

import { ChannelMux, getChannelMux } from '../../channel/server/ChannelMux.js'
import type { CloudflareBroadcastMember } from './CloudflareBroadcastMember.js'

const BROADCAST_MEMBER = Symbol.for('telefunc.cloudflare.broadcastMember')

/** The mux of a session DO, which holds its Broadcast membership: both end with this incarnation of the DO. */
function cloudflareSession(member: CloudflareBroadcastMember): ChannelMux {
  const mux = new ChannelMux({ hostId: member.id })
  mux.hostLocals.set(BROADCAST_MEMBER, member)
  return mux
}

/** The Broadcast member of the session DO this code runs in, undefined outside one. */
function currentBroadcastMember(): CloudflareBroadcastMember | undefined {
  // `cloudflareSession()` alone sets this key.
  return getChannelMux().hostLocals.get(BROADCAST_MEMBER) as CloudflareBroadcastMember | undefined
}
