// The client library's facts: the command client and subscriber socket the backend builds
// from an app's client, the backend's requests as ioredis commands of its own, a client's
// deployment and address, its wording for a command it never wrote, timed out, or redirected
// until it gave up. What a store's reply means is redisFailure.ts's.
export {
  StoreRequest,
  sendRequest,
  scriptOf,
  checkClientOptions,
  createCommandClient,
  createSubscriberSocket,
  subscriberNodeCount,
  nextReady,
  wasReady,
  lastFailure,
  ClusterNodesFailed,
  isCluster,
  deploymentOf,
  connectsAlike,
  addressOf,
  isReplyError,
  isUnsent,
  isTimedOut,
  commandTimeoutOf,
  replyOf,
  slotOf,
  servingNode,
  nodeAddress,
  formerMaster,
  REDIRECTION,
}
export type { ClientState, RedisClient, SocketState, SubscriberSocket, FormerMaster, StoreScript }

import { createHash } from 'node:crypto'
import { Writable } from 'node:stream'
import { isDeepStrictEqual } from 'node:util'
import { Cluster, Command, Redis } from 'ioredis'
import { isObject } from 'telefunc/__internal'
import { assert } from '../assert.js'
import { globalObject } from '../globalObject.js'
import { MessageSender, type OutgoingMessage } from '../ordering/messageId.js'

const { clients, sockets } = globalObject

type RedisClient = Redis | Cluster

/** What the backend keeps of a command client it made. */
type ClientState = {
  /** What its connection attempt ended with, until its next `ready` (`recordAttempts()`). */
  lastError: unknown
  /** By a Cluster's node: what each answered since the Cluster last read its slots. */
  readonly nodeErrors: Map<string, unknown>
  wasReady: boolean
  /** The wait for its next `ready` (`nextReady()`). */
  ready: Promise<void> | null
  /** The node a Cluster's subscriber was last duplicated from. */
  subscriberNode: Redis | null
}

/** What the backend keeps of a socket: the scripts it ran, by SHA1, and it as a sender of
 *  messages. Its first request of a script sends the source (EVAL), later ones the SHA1
 *  (EVALSHA), as Redis keeps a script it ran until it restarts or SCRIPT FLUSH. */
type SocketState = { readonly ran: Set<string>; readonly sender: MessageSender }

function stateOf(client: RedisClient): ClientState {
  const state = clients.get(client)
  assert(state !== undefined)
  return state
}

/** A script as the backend sends it: its source and its SHA1, by which a
 *  socket that ran it once runs it again. */
type StoreScript = { kind: 'script'; lua: string; sha: string }
type StoreCommand = { kind: 'raw'; name: string } | StoreScript

function scriptOf(lua: string): StoreScript {
  return { kind: 'script', lua, sha: createHash('sha1').update(lua).digest('hex') }
}

/** How much of a request the backend hands its socket at once: the socket's progress
 *  then shows as each slice is taken, and a large argument goes as slices of itself,
 *  never copied whole into one frame. */
const SLICE_BYTES = 1024 * 1024

const PING = '*1\r\n$4\r\nPING\r\n'

/** One request of the backend, a raw command or a script, with its arguments (a script's:
 *  its key count, its keys, then its arguments), as an ioredis command of its own, sent
 *  with `sendRequest()`. ioredis serializes it onto the socket it writes it to
 *  (`toWritable()`): a script as EVAL or EVALSHA by what that socket ran, a request over
 *  a slice slice by slice. `bytes` keeps the reply's bulk strings as bytes; `messages`
 *  are the ones it brings, whose ids are among its arguments. */
class StoreRequest extends Command {
  private readonly script: StoreScript | undefined
  /** The socket it was last written to. */
  private socket: object | undefined
  /** It was written, and Redis didn't answer that yet. */
  private unanswered: boolean
  /** Its sender was told that it failed. A Cluster can still write it, as ioredis holds it for a
   *  node that isn't connected yet, or for its next try: it then asks for nothing, so what didn't
   *  run by now never does. */
  failed: boolean
  private readonly messages: readonly OutgoingMessage[]

  constructor(
    sent: StoreCommand,
    args: (string | Buffer)[],
    bytes: boolean,
    messages: readonly OutgoingMessage[] = [],
  ) {
    let replyEncoding: BufferEncoding | null = 'utf8'
    if (bytes) replyEncoding = null
    if (sent.kind === 'raw') {
      super(sent.name, args, { replyEncoding })
      this.script = undefined
    } else {
      super('evalsha', [sent.sha, ...args], { replyEncoding })
      this.script = sent
    }
    this.messages = messages
    this.unanswered = false
    this.failed = false
  }

  /** Whether `error` is Redis's answer that the socket the request was written to no
   *  longer has its script (NOSCRIPT), which that socket then forgets: the request ran
   *  nothing, and a resend goes as EVAL. */
  lostScript(error: unknown): boolean {
    if (!replyOf(error)?.startsWith('NOSCRIPT ')) return false
    this.forgetScript()
    return true
  }

  /** The node it was written to may have refused it before it read the script. */
  private forgetScript(): void {
    if (this.script === undefined || this.socket === undefined) return
    sockets.get(this.socket)?.ran.delete(this.script.sha)
  }

  /** What `error` leaves open: ioredis also fails with a lost connection a request it never wrote to
   *  it, or that another node refused. */
  mayHaveRun(error: unknown): boolean {
    return this.unanswered || replyOf(error) !== undefined
  }

  /** From its `sendCommand()` on, as a Cluster then hears each refusal through `reject`. */
  watchRefusals(): void {
    const { reject } = this
    this.reject = (error) => {
      if (isReplyError(error)) {
        this.unanswered = false
        this.forgetScript()
      }
      reject(error)
    }
  }

  /** The slot whose node it goes to once, for a request ioredis shouldn't pick a node for: a lossy
   *  message sent again could come after a newer one, and so could a PUBLISH, which has no key, on
   *  another node. */
  get onlySlot(): number | null {
    if (this.name === 'publish') return slotOf(String(this.args[0]))
    if (this.messages.some(({ lossy }) => lossy)) return this.getSlot()
    return null
  }

  /** Ends the socket it was written to, whose reply didn't come in time: every later
   *  reply on it waits behind that one, and ioredis keeps each request it wrote there,
   *  payload included, until its reply comes. */
  endStalledSocket(): void {
    if (this.socket instanceof Writable) this.socket.destroy()
  }

  override toWritable(socket: object): string | Buffer {
    // ioredis waits for a reply to all it writes.
    if (this.failed) return PING
    this.socket = socket
    this.unanswered = true
    if (this.script !== undefined) {
      let state = sockets.get(socket)
      if (state === undefined) sockets.set(socket, (state = { ran: new Set(), sender: new MessageSender() }))
      const { ran, sender } = state
      for (const message of this.messages) message.sentBy(sender)
      const again = ran.has(this.script.sha)
      ran.add(this.script.sha)
      if (again) {
        this.name = 'evalsha'
        this.args[0] = this.script.sha
      } else {
        this.name = 'eval'
        this.args[0] = this.script.lua
      }
    }
    // A socket that isn't a Node stream gets the frame whole.
    if (!(socket instanceof Writable)) return super.toWritable(socket)
    const slices = slicesOf(framePieces(this.name, this.args))
    const last = slices.pop()
    assert(last !== undefined)
    // ioredis writes what this returns right after, so the frame reaches
    // the socket whole and in order.
    for (const slice of slices) socket.write(slice)
    return last
  }
}

/** The RESP frame of a command `name` with `args`, each `$<length>\r\n<argument>\r\n`: the text
 *  between two arguments of bytes is one piece, as each piece costs a `Buffer`. */
function framePieces(name: string, args: readonly unknown[]): (string | Buffer)[] {
  const pieces: (string | Buffer)[] = []
  let text = frameHead(name, args)
  for (const arg of args) {
    const piece = argument(arg)
    text += `$${Buffer.byteLength(piece, 'utf8')}\r\n`
    if (typeof piece === 'string') {
      text += piece
    } else {
      pieces.push(text, piece)
      text = ''
    }
    text += '\r\n'
  }
  pieces.push(text)
  return pieces
}

const frameHead = (name: string, args: readonly unknown[]) =>
  `*${args.length + 1}\r\n$${Buffer.byteLength(name, 'utf8')}\r\n${name}\r\n`

/** An argument as ioredis keeps it once it made the command: a string or bytes. */
function argument(arg: unknown): string | Buffer {
  assert(typeof arg === 'string' || Buffer.isBuffer(arg))
  return arg
}

/** The frame's pieces as slices of at most `SLICE_BYTES`: a piece longer than a
 *  slice is cut into views of itself. */
function slicesOf(pieces: readonly (string | Buffer)[]): Buffer[] {
  const slices: Buffer[] = []
  let pending: Buffer[] = []
  let pendingBytes = 0
  const flush = () => {
    const [only] = pending
    if (pending.length === 1 && only !== undefined) slices.push(only)
    else slices.push(Buffer.concat(pending, pendingBytes))
    pending = []
    pendingBytes = 0
  }
  for (const piece of pieces) {
    let left: Buffer
    if (typeof piece === 'string') left = Buffer.from(piece)
    else left = piece
    while (left.length > 0) {
      const taken = left.subarray(0, SLICE_BYTES - pendingBytes)
      pending.push(taken)
      pendingBytes += taken.length
      left = left.subarray(taken.length)
      if (pendingBytes === SLICE_BYTES) flush()
    }
  }
  if (pendingBytes > 0) flush()
  return slices
}

/** Sends `request` on `client`: its reply, as its `bytes` says. */
async function sendRequest(client: RedisClient, request: StoreRequest): Promise<unknown> {
  if (isCluster(client)) {
    const { onlySlot } = request
    // With a slot of the caller's, ioredis hands a redirection back.
    if (onlySlot !== null) void client.sendCommand(request, undefined, { slot: onlySlot })
    else void client.sendCommand(request)
    request.watchRefusals()
  } else {
    void client.sendCommand(request)
  }
  try {
    return await request.promise
  } catch (error) {
    request.failed = true
    if (isTimedOut(error)) request.endStalledSocket()
    if (isCluster(client) && isRedirection(error)) client.refreshSlotsCache()
    throw error
  }
}

/** What `RedisSubscriptions` needs of its connection. */
type SubscriberSocket = {
  connect(): Promise<void>
  subscribe(...channels: string[]): Promise<unknown>
  unsubscribe(...channels: string[]): Promise<unknown>
  ping(): Promise<unknown>
  disconnect(): void
  on(event: 'messageBuffer', listener: (channel: Buffer, frame: Buffer) => void): unknown
  on(event: 'error', listener: (error: unknown) => void): unknown
  on(event: 'close', listener: () => void): unknown
}

function isCluster(redis: RedisClient): redis is Cluster {
  return redis instanceof Cluster
}

/** What a client connects to: a Cluster's startup nodes, or a server's
 *  address, database and Sentinel name. */
function deploymentOf(redis: RedisClient): string {
  if (isCluster(redis)) return JSON.stringify(startupNodesOf(redis))
  const { path, host, port, db, sentinels, name } = redis.options
  return JSON.stringify({ path, host, port, db, sentinels, name })
}

/** A client's options past its deployment that decide how it connects: its credentials,
 *  its TLS, and which server of a Sentinel group it takes. */
const CONNECTION_OPTIONS = [
  'username',
  'password',
  'tls',
  'role',
  'preferredSlaves',
  'natMap',
  'sentinelUsername',
  'sentinelPassword',
  'sentinelTLS',
  'enableTLSForSentinelMode',
] as const
/** A Cluster's own options that decide how it reaches its nodes; its nodes'
 *  connections take its `redisOptions`. */
const CLUSTER_CONNECTION_OPTIONS = ['natMap', 'dnsLookup', 'useSRVRecords'] as const

/** Whether two clients of one deployment connect alike, compared where they
 *  are, so no secret is copied or shown. */
function connectsAlike(a: RedisClient, b: RedisClient): boolean {
  if (isCluster(a) || isCluster(b)) {
    if (!isCluster(a) || !isCluster(b)) return false
    return (
      CLUSTER_CONNECTION_OPTIONS.every((name) => isDeepStrictEqual(a.options[name], b.options[name])) &&
      CONNECTION_OPTIONS.every((name) =>
        isDeepStrictEqual(a.options.redisOptions?.[name], b.options.redisOptions?.[name]),
      )
    )
  }
  return CONNECTION_OPTIONS.every((name) => isDeepStrictEqual(a.options[name], b.options[name]))
}

/** A Cluster's startup nodes, as the app gave them. ioredis has no public accessor for
 *  them, so this reads the private field its own duplicate() reads. */
function startupNodesOf(cluster: Cluster): unknown {
  return cluster['startupNodes']
}

/** Where a client connects, as a person reads it: its startup nodes, socket path,
 *  Sentinel master or host:port, and never a credential its URL holds. */
function addressOf(redis: RedisClient): string {
  if (isCluster(redis)) {
    const nodes = startupNodesOf(redis)
    if (!Array.isArray(nodes)) return 'a Redis Cluster'
    return nodes.map(nodeAddress).join(', ')
  }
  const { path, host, port, sentinels, name } = redis.options
  if (path) return path
  if (sentinels?.length) return `Sentinel master ${name}`
  return `${host}:${port}`
}

const PORT_ONLY = /^\d+$/

/** A Cluster startup node's host and port as ioredis reads it (an object, a port, a URL
 *  or `host:port`, with its defaults), or its socket path. */
function nodeAddress(node: unknown): string {
  if (typeof node === 'number' || (typeof node === 'string' && PORT_ONLY.test(node))) {
    return `127.0.0.1:${node}`
  }
  if (typeof node === 'string') {
    if (node.startsWith('/') && !node.startsWith('//')) return node
    try {
      let address = node
      if (!node.includes('//')) address = `//${node}`
      const url = new URL(address, 'redis://localhost')
      return `${url.hostname || '127.0.0.1'}:${url.port || 6379}`
    } catch {
      return 'a startup node'
    }
  }
  if (!isObject(node)) return 'a startup node'
  let host = '127.0.0.1'
  if (typeof node.host === 'string') host = node.host
  let port: number | string = 6379
  if (typeof node.port === 'number' || typeof node.port === 'string') port = node.port
  return `${host}:${port}`
}

/** ioredis's rejection of a command it didn't write, as the backend's
 *  command client keeps no offline queue. */
const UNSENT = /^(?:Stream|Cluster) isn't (?:writeable|ready) and enableOfflineQueue options is false$/

/** ioredis's rejection of a command it never wrote. */
function isUnsent(error: unknown): boolean {
  return error instanceof Error && UNSENT.test(error.message)
}

/** ioredis's rejection of a command whose reply didn't come within its
 *  client's `commandTimeout`. */
function isTimedOut(error: unknown): boolean {
  return error instanceof Error && error.message === 'Command timed out'
}

/** How long a command of `redis` waits for its reply, a Cluster's by its
 *  nodes' options; undefined: without end. */
function commandTimeoutOf(redis: RedisClient): number | undefined {
  if (isCluster(redis)) return redis.options.redisOptions?.commandTimeout
  return redis.options.commandTimeout
}

/** ioredis's rejection of a Cluster command once its redirections ran out, holding
 *  the reply that ended it. ioredis counts the app's `maxRedirections` down on
 *  every reply that fails a try, before it reads the reply, so at 0 the first
 *  reply ends the command, whatever it is. */
const GAVE_UP = /^Too many Cluster redirections\. Last error: ReplyError: /

/** The reply that ended a command, as Redis worded it, also where ioredis gave the command up
 *  on a Cluster once its redirections ran out. Every try before that one was redirected, so it
 *  didn't run: ioredis tries a command again only on MOVED, ASK, TRYAGAIN and CLUSTERDOWN, each
 *  answered before the command runs, as the backend's command client never retries a
 *  closed connection (`retryDelayOnFailover: 0`, `createCommandClient()`). So the
 *  last reply tells what the command did. */
function replyOf(error: unknown): string | undefined {
  if (!(error instanceof Error)) return undefined
  const gaveUp = GAVE_UP.exec(error.message)
  if (gaveUp !== null) return error.message.slice(gaveUp[0].length)
  if (isReplyError(error)) return error.message
  return undefined
}

/** An error Redis replied with, as ioredis gives it: by its name, as an app may load
 *  another copy of the errors' class. */
function isReplyError(error: unknown): error is Error {
  return error instanceof Error && error.name === 'ReplyError'
}

/** ioredis's own default. */
const SLOTS_REFRESH_MS = 5_000

/** How long a command of the backend waits for its reply where the app's
 *  client sets no `commandTimeout`. */
const COMMAND_TIMEOUT_MS = 15_000

/** Rejects client options the Redis backend can't support, before any
 *  backend lookup or connection change. */
function checkClientOptions(redis: RedisClient): void {
  // A Cluster copies redisOptions.keyPrefix to its own options, so this reads either form.
  if (redis.options.keyPrefix) {
    throw new Error(
      "installRedis(): ioredis keyPrefix isn't supported (it doesn't apply to Pub/Sub channels). Use " +
        'installRedis(redis, { prefix }) instead',
    )
  }
  // ioredis's Sentinel connector takes the server whose role is `role`,
  // the primary unless the app sets 'slave'.
  if (!isCluster(redis) && redis.options.sentinels?.length && redis.options.role === 'slave') {
    throw new Error(
      "installRedis(): the client's Sentinel role is 'slave', so it reaches a replica, and Telefunc writes to the " +
        'primary: leave out `role`',
    )
  }
}

/** A clone of the app's client for the backend's commands: it never resends a command
 *  (at-most-once), never holds one it can't write yet (`nextReady()` waits for it to be
 *  ready instead), fails one whose reply doesn't come in time, and reads masters only
 *  (Room reads are strongly consistent). */
function createCommandClient(redis: RedisClient): RedisClient {
  const commandTimeout = commandTimeoutOf(redis) ?? COMMAND_TIMEOUT_MS
  let commands: RedisClient
  if (isCluster(redis)) {
    commands = redis.duplicate([], {
      scaleReads: 'master',
      // A closed connection fails its command (`replyOf()` counts on it).
      retryDelayOnFailover: 0,
      enableOfflineQueue: false,
      // How soon a failover is seen by the subscriptions, which its slot map tells
      // (RedisConnection), whatever the app's client refreshes at.
      slotsRefreshInterval: SLOTS_REFRESH_MS,
      // Autopipelining batches a Cluster command by the node of its first
      // argument, which for a script with a variable key count is the count, and
      // refuses a batch whose keys span masters.
      enableAutoPipelining: false,
      redisOptions: {
        ...redis.options.redisOptions,
        maxRetriesPerRequest: 0,
        reconnectOnError: null,
        commandTimeout,
      },
    })
  } else {
    commands = redis.duplicate({
      maxRetriesPerRequest: 0,
      reconnectOnError: null,
      enableOfflineQueue: false,
      commandTimeout,
      // Autopipelining holds a command until the next tick and writes it in a batch,
      // which alone reaches the socket: each of the backend's commands is written when
      // it is sent, as on its Cluster client.
      enableAutoPipelining: false,
    })
  }
  recordAttempts(commands)
  return commands
}

/** Keeps what the client's connection attempt ended with, from the client's start,
 *  for `nextReady()`: a wait that starts after the attempt failed, or after the
 *  client ended, still rejects with it. Its last error, and for a Cluster each node's
 *  since the Cluster last read its slots, which it does from the first node that
 *  answers; a `ready` clears them. A connection error reaches the backend as its
 *  command's rejection, not as an event. */
function recordAttempts(client: RedisClient): void {
  const state: ClientState = {
    lastError: new Error('Connection is closed.'),
    nodeErrors: new Map(),
    wasReady: false,
    ready: null,
    subscriberNode: null,
  }
  clients.set(client, state)
  client.on('error', (error: unknown) => {
    state.lastError = error
  })
  if (isCluster(client)) {
    client.on('node error', (error: unknown, node: string) => void state.nodeErrors.set(node, error))
    client.on('refresh', () => state.nodeErrors.clear())
  }
  client.on('ready', () => {
    state.wasReady = true
    state.lastError = new Error('Connection is closed.')
    state.nodeErrors.clear()
  })
}

/** A key's Cluster slot. */
function slotOf(key: string): number {
  return new Command('exists', [key]).getSlot()
}

/** The node that serves `key`, connected: a Cluster connects to a node with its first command. */
async function servingNode(client: RedisClient, key: string): Promise<Redis> {
  if (!isCluster(client)) return client
  await client.exists(key)
  const [address] = client.slots[slotOf(key)] ?? []
  const node = client.nodes('master').find(({ options }) => nodeAddress(options) === address)
  if (node === undefined) throw new Error('Connection is closed.')
  return node
}

/** Replication evidence from a Cluster node that used to serve a slot. A partial resync
 *  leaves the old replication ID in `master_replid2`. */
type FormerMaster = {
  readonly master: boolean
  readonly history: string
  readonly previous: string | null
  /** Whether, as master, it serves `key`'s slot: a command on the key that it
   *  redirects (`MOVED`, or `ASK` while it migrates the slot's keys) says it
   *  doesn't; null where it answers otherwise. */
  serves(key: string): Promise<boolean | null>
  /** A replica serves keyed reads only if this connection can enter READONLY mode. */
  replicaReader(): Promise<Redis | null>
  close(): void
}

/** How long the backend waits on the master a slot had, which a failover may have taken down. */
const FORMER_MASTER_MS = 2_000

// The lines of `INFO replication` a former master is judged by.
const REPLICATION_ID = /^master_replid:(\w+)/m
const PREVIOUS_REPLICATION_ID = /^master_replid2:(\w+)/m
const MASTER_ROLE = /^role:master\r?$/m
/** The all-zero replication ID of a replica that never followed another history. */
const NO_REPLICATION_ID = /^0+$/
/** A Cluster's redirection of a command to another node, which ioredis
 *  follows until its redirections run out. */
const REDIRECTION = /^(MOVED|ASK) /

/** A redirection ioredis handed back (`sendRequest()`). */
function isRedirection(error: unknown): boolean {
  return isReplyError(error) && REDIRECTION.test(error.message)
}

/** `node`, a Cluster node as the slot map named it; null where it can't be
 *  reached or answers otherwise. */
async function formerMaster(cluster: Cluster, node: string): Promise<FormerMaster | null> {
  const at = node.lastIndexOf(':')
  const redis = new Redis({
    ...cluster.options.redisOptions,
    host: node.slice(0, at),
    port: Number(node.slice(at + 1)),
    lazyConnect: true,
    connectTimeout: FORMER_MASTER_MS,
    commandTimeout: FORMER_MASTER_MS,
    maxRetriesPerRequest: 0,
    retryStrategy: () => null,
  })
  redis.on('error', () => {})
  const info = await readReplication(redis)
  let history: string | undefined
  if (info !== null) history = REPLICATION_ID.exec(info)?.[1]
  if (info === null || history === undefined) {
    redis.disconnect()
    return null
  }
  let previous = PREVIOUS_REPLICATION_ID.exec(info)?.[1] ?? null
  // A replica that never followed another history has an all-zero one.
  if (previous !== null && NO_REPLICATION_ID.test(previous)) previous = null
  let reader: Promise<Redis | null> | undefined
  return {
    master: MASTER_ROLE.test(info),
    history,
    previous,
    async serves(key) {
      try {
        await redis.exists(key)
        return true
      } catch (error) {
        if (error instanceof Error && REDIRECTION.test(error.message)) return false
        return null
      }
    },
    replicaReader() {
      return (reader ??= redis.readonly().then(
        () => redis,
        () => null,
      ))
    },
    close: () => redis.disconnect(),
  }
}

/** Replication INFO doesn't require the optional READONLY grant. */
async function readReplication(redis: Redis): Promise<string | null> {
  try {
    await redis.connect()
    return await redis.info('replication')
  } catch {
    return null
  }
}

/** A fresh, unconnected subscriber that never retries on its own; on a
 *  Cluster it sits on a live node. */
async function createSubscriberSocket(redis: RedisClient): Promise<SubscriberSocket> {
  let source: Redis
  if (isCluster(redis)) {
    // A Cluster fills its node pool just before it is ready.
    if (redis.status !== 'ready') await nextReady(redis)
    // Every Cluster node, replica or master, delivers every PUBLISH to its subscribers. A
    // failed node stays pooled until the Cluster uses it, and a promoted replica keeps
    // its label until a refresh, so each reconnect starts after the last node used.
    const nodes = subscriberNodesOf(redis)
    const state = stateOf(redis)
    let next = 0
    if (state.subscriberNode !== null) next = (nodes.indexOf(state.subscriberNode) + 1) % nodes.length
    const node = nodes[next]
    if (node === undefined) throw new Error('Redis Cluster has no available nodes')
    state.subscriberNode = node
    source = node
  } else {
    source = redis
  }
  return source.duplicate({
    connectionName: `telefunc-subscriber-${crypto.randomUUID()}`,
    autoResubscribe: false,
    lazyConnect: true,
    retryStrategy: () => null,
    // Its unanswered pings find a silent connection
    // (`RedisSubscriptions.ping()`), which a command deadline would end.
    commandTimeout: undefined,
  })
}

/** The nodes a Cluster's subscriber may sit on, in its pool's order: a failed node
 *  stays pooled until the Cluster uses it. */
function subscriberNodesOf(redis: Cluster): Redis[] {
  return redis.nodes('all').filter((candidate) => candidate.status !== 'end')
}

/** How many nodes the subscriber tries in turn before a refusal of its login stands: each
 *  node of a Cluster, as each reconnect starts after the last node used
 *  (`createSubscriberSocket()`), and a server's one. */
function subscriberNodeCount(redis: RedisClient): number {
  if (!isCluster(redis)) return 1
  return Math.max(subscriberNodesOf(redis).length, 1)
}

/** A Cluster's connect that closed after its nodes failed, with each node's last error
 *  (`endedWith()`): what the nodes replied tells a refused login from a node that is only
 *  unreachable (`redisFailure()`). Only the backend reads it. */
class ClusterNodesFailed extends Error {
  readonly nodeErrors: readonly unknown[]
  constructor(nodeErrors: readonly unknown[]) {
    super('Every node of the Redis Cluster that was tried failed')
    this.nodeErrors = nodeErrors
  }
}

/** The client's next `ready`, one wait for everything that waits meanwhile: the commands
 *  made while it reconnects, and the subscriber sockets a Cluster opens before it is
 *  ready. It rejects once the connection closes first, which is when ioredis would fail a
 *  command it held, or at once if the client ended: with what its attempt ended with
 *  (`endedWith()`). Every failed connect of a Cluster closes, whether it retries or ends.
 *  A client made with `lazyConnect` connects here. */
function nextReady(client: RedisClient): Promise<void> {
  const state = stateOf(client)
  if (state.ready !== null) return state.ready
  if (client.status === 'end') return Promise.reject(endedWith(state))
  const ready = new Promise<void>((resolve, reject) => {
    const settle = () => {
      client.off('ready', onReady)
      client.off('close', onClose)
      client.off('end', onClose)
      state.ready = null
    }
    const onReady = () => {
      settle()
      resolve()
    }
    const onClose = () => {
      settle()
      reject(endedWith(state))
    }
    client.once('ready', onReady)
    client.once('close', onClose)
    client.once('end', onClose)
  })
  state.ready = ready
  if (client.status === 'wait') void client.connect().catch(() => {})
  return ready
}

function wasReady(client: RedisClient): boolean {
  return stateOf(client).wasReady
}

/** What the client's last connection attempt ended with. */
function lastFailure(client: RedisClient): unknown {
  return endedWith(stateOf(client))
}

/** What the client's last connection attempt ended with (`recordAttempts()`): for a
 *  Cluster whose nodes failed, each node's error (`ClusterNodesFailed`), as ioredis's own
 *  error keeps only the last node's; else its last error. */
function endedWith({ lastError, nodeErrors }: ClientState): unknown {
  if (nodeErrors.size === 0) return lastError
  return new ClusterNodesFailed([...nodeErrors.values()])
}
