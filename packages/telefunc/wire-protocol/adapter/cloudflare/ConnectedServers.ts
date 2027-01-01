export { ConnectedServers, SERVER_LEFT, SERVER_TAG }
export type { ServerHello, ServerSocket }

import { getOrCreate } from '../../../utils/getOrCreate.js'
import { hasProp } from '../../../utils/hasProp.js'
import { assert } from '../../../utils/assert.js'
import type { OrderingInfo } from '../../backend/driverOrdering.js'
import type { MemberPlacement, ServerEnd } from './extensions.js'
import type { KeptMessages, Place } from './KeptMessages.js'
import type { MissedAfter, TakenScopes } from './ServerConnection.js'
import { MissedMarks } from './MissedMarks.js'
import { sessionOf, serverOf } from './serverNames.js'
import { textColumn, type DurableStorage } from './sqlStorage.js'

// The servers (session Durable Objects) that take messages from this object, each by the
// one WebSocket it opened to it. The socket stays open while this object sleeps and ends
// with its server, so a server is connected exactly as long as it can be sent to, and
// nothing about it is renewed. The types name no Cloudflare global, so that
// telefunc/__internal type-checks without @cloudflare/workers-types.

/** What a server says as it connects: its connection's name (`serverNames.ts`), the bucket
 *  its session was placed in, the extension it wants and the first scope it takes. */
type ServerHello = { connection: string; bucket: string; extension: string | null; scope: string | null }

type ServerSocket = {
  close(code: number, reason: string): void
  serializeAttachment(value: unknown): void
  deserializeAttachment(): unknown
}
type ServerSocketHost = {
  readonly storage: DurableStorage
  acceptWebSocket(socket: ServerSocket, tags: string[]): void
  getWebSockets(tag: string): ServerSocket[]
}

/** Whose messages the servers take: the extension this object belongs to, if any. */
type ServersOwner = {
  /** Whether anything more comes on `scope`: a server can't take one that ended. */
  hasScope(scope: string): boolean
  /** The server's last connection here ended. */
  serverEnded(server: string, end: ServerEnd): void
}

type Attachment = { connection: string; bucket: string; scopes: string[]; last?: OrderingInfo }
type AttachedScopes = { names: string[]; characters: number }

type Connected = {
  attachment?: Attachment
  connection: string
  bucket: string
  socket: ServerSocket
  /** The scopes it takes, each with whether its socket's attachment holds it. */
  scopes: Map<string, 'attached' | 'stored'>
  /** This object's last message (`Place.at`) as the connection opened, 0 where an earlier run opened it. */
  openedAt: number
}

/** Tells a server's socket from a page's. */
const SERVER_TAG = 'telefunc:server'
/** The close code of a server that needs nothing more here. */
const SERVER_LEFT = 1000
/** The close code of a connection this object gave up: its server opens another if it still runs. */
const CONNECTION_DROPPED = 4000
/** The characters of scopes an attachment holds: two bytes each at most, of the 16 KB it may have. */
const ATTACHED_SCOPES_MAX = 7_500

class ConnectedServers {
  private readonly host: ServerSocketHost
  private readonly owner: ServersOwner
  /** By the id of the server's session Durable Object. */
  private readonly servers = new Map<string, Connected>()
  /** By scope, the servers that take it, by that id, and the last kept message that went out
   *  on it since (`Place.at`). */
  private readonly takers = new Map<string, { placements: Map<string, MemberPlacement>; lastAt: number }>()
  /** A disconnected session's scopes until its first miss or the end of its wait. */
  private readonly cutOff = new Map<string, Connected['scopes']>()
  private readonly marks: MissedMarks
  /** What `remember()` got last. One server's socket, that of `holder`, keeps it while this object sleeps. */
  last: OrderingInfo | undefined
  private holder: Connected | undefined

  constructor(host: ServerSocketHost, owner: ServersOwner) {
    this.host = host
    this.owner = owner
    const { sql } = host.storage
    sql.exec(
      'CREATE TABLE IF NOT EXISTS telefunc_server_scope ' +
        '(connection TEXT NOT NULL, scope TEXT NOT NULL, PRIMARY KEY (connection, scope)) WITHOUT ROWID',
    )
    for (const socket of host.getWebSockets(SERVER_TAG)) {
      const attached = attachmentOf(socket)
      if (attached === null) continue
      const { connection, bucket } = attached
      const connected = this.add({ connection, bucket, attachment: attached, socket, scopes: new Map(), openedAt: 0 })
      if (attached.last !== undefined) {
        this.last = attached.last
        this.holder = connected
      }
      for (const scope of attached.scopes) this.addScope(connected, scope, 'attached')
    }
    for (const row of sql.exec('SELECT connection, scope FROM telefunc_server_scope').toArray()) {
      const connection = textColumn(row, 'connection')
      const connected = this.connected(connection)
      if (connected === undefined) this.deleteStored(connection)
      else this.addScope(connected, textColumn(row, 'scope'), 'stored')
    }
    this.marks = new MissedMarks(sql, { knowsServers: this.servers.size > 0 })
  }

  /** False, and nothing changed, where the server's first scope ended. It replaces the
   *  connection its session Durable Object had, whose earlier run, if it was one, is gone.
   *  `openedAt`: this object's last message. */
  open(socket: ServerSocket, hello: ServerHello, openedAt: number): boolean {
    const { connection, bucket, scope } = hello
    if (scope !== null && !this.owner.hasScope(scope)) return false
    this.host.acceptWebSocket(socket, [SERVER_TAG])
    const earlier = this.servers.get(sessionOf(connection))
    if (earlier !== undefined) this.drop(earlier)
    const connected = this.add({ connection, bucket, socket, scopes: new Map(), openedAt })
    const attached = attachedScopes(connected)
    if (scope !== null) this.placeScope(connected, scope, attached)
    this.attach(connected, attached.names)
    if (earlier !== undefined && serverOf(earlier.connection) !== serverOf(connection)) {
      this.owner.serverEnded(serverOf(earlier.connection), 'gone')
    }
    return true
  }

  /** The socket closed: its server's connection ended, unless it has another or was given up here. */
  closed(socket: ServerSocket, code: number): void {
    const connection = attachmentOf(socket)?.connection
    if (connection === undefined) return
    const connected = this.connected(connection)
    if (connected === undefined) return
    this.remove(connected)
    socket.serializeAttachment(null)
    let end: ServerEnd = 'broke'
    if (code === SERVER_LEFT) end = 'left'
    else this.cut(connected)
    this.owner.serverEnded(serverOf(connection), end)
  }

  /** Whether the connection is open here: a write that names one that isn't changes nothing. */
  hasConnection(connection: string): boolean {
    return this.connected(connection) !== undefined
  }

  hasServer(server: string): boolean {
    const connected = this.servers.get(sessionOf(server))
    return connected !== undefined && serverOf(connected.connection) === server
  }

  /** Take the scopes in the turn that returns the last page, so the server gets everything after it. */
  takeWithMissed(connection: string, scopes: string[], after: MissedAfter, kept: KeptMessages): TakenScopes | null {
    if (!this.hasConnection(connection)) return null
    const missing = this.marks.isMissing(sessionOf(connection), after.since)
    const missed = kept.missed(after.places, missing)
    if (missed.more) return { ...missed, refused: [] }
    const refused = this.take(connection, scopes)
    if (refused === null) return null
    return { ...missed, refused }
  }

  /** Returns the scopes that ended, which it doesn't take, or null where the connection
   *  isn't open here. */
  take(connection: string, scopes: readonly string[]): string[] | null {
    const connected = this.connected(connection)
    if (connected === undefined) return null
    const refused: string[] = []
    const attached = attachedScopes(connected)
    for (const scope of scopes) {
      if (connected.scopes.has(scope)) continue
      if (!this.owner.hasScope(scope)) {
        refused.push(scope)
        continue
      }
      this.placeScope(connected, scope, attached)
    }
    this.attach(connected, attached.names)
    return refused
  }

  /** False where the connection isn't open here. */
  release(connection: string, scopes: readonly string[]): boolean {
    const connected = this.connected(connection)
    if (connected === undefined) return false
    const { sql } = this.host.storage
    for (const scope of scopes) {
      if (connected.scopes.get(scope) === 'stored') {
        sql.exec('DELETE FROM telefunc_server_scope WHERE connection = ? AND scope = ?', connection, scope)
      }
      connected.scopes.delete(scope)
      this.removeTaker(connection, scope)
    }
    this.attach(connected, attachedScopes(connected).names)
    return true
  }

  /** Keeps `last` while this object sleeps, as long as a server is connected. */
  remember(last: OrderingInfo): void {
    this.last = last
    const holder = this.holder ?? this.servers.values().next().value
    if (holder !== undefined) this.attach(holder, attachedScopes(holder).names)
  }

  /** The session Durable Objects that take one of `scopes`, each once. */
  takersOf(scopes: readonly string[]): MemberPlacement[] {
    const placements = new Map<string, MemberPlacement>()
    for (const scope of scopes) {
      for (const [session, placement] of this.takers.get(scope)?.placements ?? []) placements.set(session, placement)
    }
    return [...placements.values()]
  }

  /** The kept message at `at` goes out on `scopes`: the one before it on each, 0 where none
   *  went out since a server took it. It is marked who doesn't get it. */
  follow(scopes: readonly string[], at: number): number[] {
    this.marks.messageSent()
    for (const [session, taken] of this.cutOff) {
      const missing = scopes.some((scope) => taken.has(scope) && !this.takers.get(scope)?.placements.has(session))
      if (missing) this.markMissed(session)
    }
    return scopes.map((scope) => {
      const taken = this.takers.get(scope)
      if (taken === undefined) return 0
      const before = taken.lastAt
      taken.lastAt = at
      return before
    })
  }

  /** A server that missed a delivery reconnects to ask for it. A newer connection already did. */
  reconnect(sessions: readonly string[], place?: Place): void {
    for (const session of sessions) {
      const connected = this.servers.get(session)
      if (place !== undefined && connected !== undefined && connected.openedAt >= place.at) continue
      if (connected !== undefined) {
        this.drop(connected)
        this.cut(connected)
        this.owner.serverEnded(serverOf(connected.connection), 'broke')
      }
      // The socket may have closed before the delivery failed.
      if (place !== undefined) this.markMissed(session)
    }
  }

  /** The server whose connection broke has another, or isn't waited for any longer. */
  settled(server: string): void {
    this.cutOff.delete(sessionOf(server))
  }

  private cut({ connection, scopes }: Connected): void {
    this.cutOff.set(sessionOf(connection), scopes)
  }

  private markMissed(session: string): void {
    if (this.cutOff.delete(session)) this.marks.missedBy(session)
  }

  private connected(connection: string): Connected | undefined {
    const connected = this.servers.get(sessionOf(connection))
    if (connected?.connection !== connection) return undefined
    return connected
  }

  private add(connected: Connected): Connected {
    this.servers.set(sessionOf(connected.connection), connected)
    return connected
  }

  private placeScope(connected: Connected, scope: string, attached: AttachedScopes): void {
    if (attached.characters + scope.length <= ATTACHED_SCOPES_MAX) {
      attached.names.push(scope)
      attached.characters += scope.length
      return this.addScope(connected, scope, 'attached')
    }
    this.host.storage.sql.exec(
      'INSERT INTO telefunc_server_scope (connection, scope) VALUES (?, ?)',
      connected.connection,
      scope,
    )
    this.addScope(connected, scope, 'stored')
  }

  private addScope(connected: Connected, scope: string, kept: 'attached' | 'stored'): void {
    connected.scopes.set(scope, kept)
    const session = sessionOf(connected.connection)
    const { placements } = getOrCreate(this.takers, scope, () => ({ placements: new Map(), lastAt: 0 }))
    placements.set(session, { member: session, bucket: connected.bucket })
  }

  private removeTaker(connection: string, scope: string): void {
    const placements = this.takers.get(scope)?.placements
    placements?.delete(sessionOf(connection))
    if (placements?.size === 0) this.takers.delete(scope)
  }

  /** Its socket counts as open here until its server answers the close, so its attachment
   *  goes first: a later run of this object leaves it out. */
  private drop(connected: Connected): void {
    this.remove(connected)
    connected.socket.serializeAttachment(null)
    connected.socket.close(CONNECTION_DROPPED, 'dropped')
  }

  private remove({ connection, scopes }: Connected): void {
    this.servers.delete(sessionOf(connection))
    for (const scope of scopes.keys()) this.removeTaker(connection, scope)
    if ([...scopes.values()].includes('stored')) this.deleteStored(connection)
    if (this.holder?.connection !== connection) return
    this.holder = undefined
    if (this.last !== undefined) this.remember(this.last)
  }

  private attach(connected: Connected, scopes: string[]): void {
    const { socket, connection, bucket } = connected
    const attachment: Attachment = { ...connected.attachment, connection, bucket, scopes }
    this.holder ??= connected
    if (this.holder === connected) attachment.last = this.last
    socket.serializeAttachment(attachment)
  }

  private deleteStored(connection: string): void {
    this.host.storage.sql.exec('DELETE FROM telefunc_server_scope WHERE connection = ?', connection)
  }
}

function attachedScopes({ scopes }: Connected): AttachedScopes {
  const names: string[] = []
  let characters = 0
  for (const [scope, where] of scopes) {
    if (where === 'stored') continue
    names.push(scope)
    characters += scope.length
  }
  return { names, characters }
}

/** What `attach()` left with a socket; null once this object gave its connection up. */
function attachmentOf(socket: ServerSocket): Attachment | null {
  const value = socket.deserializeAttachment()
  if (value === null) return null
  assert(hasProp(value, 'connection', 'string') && hasProp(value, 'bucket', 'string'))
  assert(hasProp(value, 'scopes', 'string[]'))
  return value
}
