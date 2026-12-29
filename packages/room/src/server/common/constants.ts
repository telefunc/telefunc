export {
  ROOM_CLOUDFLARE_EXTENSION,
  ROOM_DIRECTORY_CLOUDFLARE_EXTENSION,
  ROOM_CLOUDFLARE_PREFIX,
  ROOM_HEARTBEAT_INTERVAL_MS,
  ROOM_LEASE_TTL_MS,
  ROOM_LAST_CALL_MS,
  ROOM_REPLAY_HOLD_BYTES_MAX,
  ROOM_REPLAY_HOLD_ENTRY_BYTES,
  ROOM_TAIL_ATTACH_TIMEOUT_MS,
  ROOM_DEMAND_TTL_MS,
  ROOM_DM_ACK_TIMEOUT_MS,
  ROOM_HORIZON_MS,
  ROOM_EMPTY_TIMEOUT_MS,
  ROOM_DEPARTURE_TIMEOUT_MS,
  ROOM_MEMBER_NAMED_LANES_MAX,
  ROOM_GOSSIP_IN_FLIGHT_MAX,
  ROOM_BACKEND_CALLS_IN_FLIGHT_MAX,
  ROOM_ROSTER_PART_MEMBERS,
  ROOM_DEMAND_PAGE_ENTRIES,
  ROOM_META_REPAIR_MS,
  ROOM_TOMBSTONE_TTL_MS,
  ROOM_DEPARTING_RECORD_MS,
  ROOM_DEPARTING_RECORD_MAX_BYTES,
  ROOM_CLOSE_LEASE_MS,
  PART_CLOSING_MS,
  ROOM_LAPSE_AFTER_CLOSE_MS,
  ROOM_UNRENEWED_LAPSE_MS,
  ROOM_ALLOW_USAGE,
}

const ROOM_HEARTBEAT_INTERVAL_MS = 30_000
// Three heartbeats: a server's lease in a room lapses only after several
// renewals in a row were missed.
const ROOM_LEASE_TTL_MS = ROOM_HEARTBEAT_INTERVAL_MS * 3
// What a lapsed lease gets once more before it is ended: time for its server's next
// heartbeat. A second less than one, so the next heartbeat of the server that found it
// lapsed ends it, where the whole interval would have it come just too early.
const ROOM_LAST_CALL_MS = ROOM_HEARTBEAT_INTERVAL_MS - 1_000
// The live frames a holder's replays hold back; past it they go out at once, and a
// retained frame read later goes out only on a lane the holder got nothing on meanwhile.
const ROOM_REPLAY_HOLD_BYTES_MAX = 1024 * 1024
// What holding a frame retains besides its bytes (178 bytes measured), so empty frames count too.
const ROOM_REPLAY_HOLD_ENTRY_BYTES = 256
// Each half of the fetched-tail handoff has an independent bounded lease.
const ROOM_TAIL_ATTACH_TIMEOUT_MS = 60_000
// Three heartbeats tolerate two missed demand refreshes before expiring a crashed watcher.
const ROOM_DEMAND_TTL_MS = ROOM_HEARTBEAT_INTERVAL_MS * 3
const ROOM_DM_ACK_TIMEOUT_MS = 60_000
/** The horizon: how long Room waits for its lanes' readiness, a delivery handoff, or a
 *  lost lane's head read; driver attempts have none. */
const ROOM_HORIZON_MS = 60_000
// LiveKit's defaults: an unheld room nobody joined closes after 5 minutes, one
// a member had joined after 20 seconds.
const ROOM_EMPTY_TIMEOUT_MS = 300_000
const ROOM_DEPARTURE_TIMEOUT_MS = 20_000
// An instance serves a member from its every-track lane once its holders
// name more than this many of its tracks.
const ROOM_MEMBER_NAMED_LANES_MAX = 16
// Demand pages an instance keeps in flight; the rest wait as entries.
const ROOM_GOSSIP_IN_FLIGHT_MAX = 64
// Backend calls a pass over members, leases, rooms or retained frames keeps in
// flight: it costs a round trip per 64.
const ROOM_BACKEND_CALLS_IN_FLIGHT_MAX = 64
// The members in one frame of a roster, so neither end stringifies or
// parses a whole room in one turn.
const ROOM_ROSTER_PART_MEMBERS = 1024
// The demand entries in one frame, likewise for a heartbeat's whole report.
const ROOM_DEMAND_PAGE_ENTRIES = 1024
// A meta change or a control frame waiting this long for the one before it:
// that one's writer crashed between its exchange and its publish, or the
// lane lost it, so a whole read repairs it.
const ROOM_META_REPAIR_MS = 1_000
const ROOM_TOMBSTONE_TTL_MS = 60_000
// How long a member's departing record outlives its leave: several heartbeats, each of
// which reads the roster of a view behind the control lane, so a view that missed the
// leave event reads the record before the backend expires it.
const ROOM_DEPARTING_RECORD_MS = ROOM_HEARTBEAT_INTERVAL_MS * 4
// The largest departing record that says who left: half of what a Durable Object's row
// takes, the smallest limit of a store.
const ROOM_DEPARTING_RECORD_MAX_BYTES = 4 * 1024 * 1024
// A close's lease, which another server takes over once it lapses.
const ROOM_CLOSE_LEASE_MS = 15_000
// How long the close of a part waits for a host that stopped without a word: a save of its
// may take 30 seconds.
const PART_CLOSING_MS = 35_000
/** How long past an unheld room's close its head lapses: the close that
 *  server's timer starts lands well before. */
const ROOM_LAPSE_AFTER_CLOSE_MS = 5_000
// A held room no server has renewed for that long has no server left.
const ROOM_UNRENEWED_LAPSE_MS = 10 * ROOM_HEARTBEAT_INTERVAL_MS
/** The name Room's Cloudflare extension registers its `durableObject` under. */
const ROOM_CLOUDFLARE_EXTENSION = 'room'
/** The name a region's directory registers its `durableObject` under. */
const ROOM_DIRECTORY_CLOUDFLARE_EXTENSION = 'room-directory'
/** Room shares the Telefunc Durable Object namespace with sessions and
 *  Broadcast, and Broadcast's routes with its keys, so each of its Durable
 *  Object names and route keys starts with this. */
const ROOM_CLOUDFLARE_PREFIX = '__telefunc_room__:'
/** What `Room.allow()` says of a room Room's server code didn't make. */
const ROOM_ALLOW_USAGE = 'Room.allow() expects a room obtained from Room.get()/Room.create()'
