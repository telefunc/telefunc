export { RedisConnection }

import { BackendError, NotRunError } from 'telefunc/__internal'
import { assert } from '../assert.js'
import {
  connectsAlike,
  createCommandClient,
  createSubscriberSocket,
  formerMaster,
  isCluster,
  isReplyError,
  lastFailure,
  nextReady,
  sendRequest,
  servingNode,
  StoreRequest,
  wasReady,
  type RedisClient,
  type SubscriberSocket,
} from './ioredis.js'
import { KeepBudget } from '../sending/KeepBudget.js'
import { assertKeyPrefix } from '../commands/keys.js'
import { LostConnections } from './LostConnections.js'
import type { OutgoingMessage } from '../ordering/messageId.js'
import type { RawCommand } from '../commands/rawCommands.js'
import { redisFailure } from './redisFailure.js'
import type { Invocation, RedisCommand, RedisWrite } from '../commands/commands.js'
import { list } from '../commands/replies.js'
import { RedisSubscriptions } from '../subscriptions/RedisSubscriptions.js'
import { WaitingSends } from '../sending/WaitingSends.js'

type RedisConnectionOptions = { redis: RedisClient; prefix: string }

/** One Redis deployment as the Broadcast and Room drivers reach it: the
 *  backend's command client, the key prefix, and the one subscriber
 *  connection their subscriptions share. */
class RedisConnection {
  readonly prefix: string
  readonly subscriptions: RedisSubscriptions
  /** Broadcast's and Room's: their queues are channel and key names, which never collide. */
  readonly sends: WaitingSends
  /** Broadcast's and Room's: one server's messages. */
  readonly kept = new KeepBudget()
  private readonly lost = new LostConnections()
  private commands: RedisClient
  /** The app client `commands` was made from. */
  private source: RedisClient
  /** The app clients installed with this backend, with their `end` listeners: its command
   *  client ends once the last one does. */
  private readonly holders = new Map<RedisClient, () => void>()
  /** The last holder ended, so `commands` was disconnected; its socket may still be closing. */
  private commandsEnded = false

  constructor({ redis, prefix }: RedisConnectionOptions) {
    assertKeyPrefix(prefix)
    this.source = redis
    this.commands = this.makeCommandClient(redis)
    // Pub/Sub channels span every database, so a standalone client's names carry its database.
    if (isCluster(this.commands)) this.prefix = prefix
    else this.prefix = `${prefix}${this.commands.options.db ?? 0}:`
    this.subscriptions = new RedisSubscriptions(this)
    this.sends = new WaitingSends(this)
  }

  /** A fresh, unconnected subscriber socket on the current command client,
   *  which never retries on its own. */
  openSubscriberSocket(): Promise<SubscriberSocket> {
    return createSubscriberSocket(this.commands)
  }

  /** The command client, which the drivers ask whether it is a Cluster and the subscriber
   *  names in its failures; commands go through `send()` and `run()`. */
  get client(): RedisClient {
    return this.commands
  }

  /** From here on, what the command client's lost connections sent for `key` either ran or never will. */
  async endLostConnections(key: string): Promise<void> {
    if (this.lost.none) return
    const client = this.commands
    try {
      await this.lost.end(await servingNode(client, key))
    } catch (error) {
      throw redisFailure(error, client, false)
    }
  }

  get isReady(): boolean {
    return this.commands.status === 'ready'
  }

  /** The command client was ready before, so where it isn't now, its connection was lost. */
  get wasReady(): boolean {
    return wasReady(this.commands)
  }

  /** The command client's next `ready`; rejects, as the backend reports it, once a connect fails first. */
  async nextReady(): Promise<void> {
    const client = this.commands
    try {
      await nextReady(client)
    } catch (error) {
      const failure = redisFailure(error, client, false)
      // Waiting for a client that the app ended would never help.
      if (this.commands.status === 'end' && failure instanceof NotRunError) throw new BackendError(failure)
      throw failure
    }
  }

  /** What a send is told that can't wait for the command client any longer. */
  unreachable(): unknown {
    return redisFailure(lastFailure(this.commands), this.commands, false)
  }

  /** Sends the raw read `command` with `args` once the command client is ready:
   *  its reply, as the command reads it. */
  async send<Output>(command: RawCommand<Output>, ...args: (string | Buffer)[]): Promise<Output> {
    const request = () => new StoreRequest(command, args, command.bytes)
    return command.parse(await this.dispatch(false, request))
  }

  /** Sends the request `request()` makes on the command client once it is ready;
   *  a failure of Redis rejects as the backend reports it, with what this
   *  dispatch proves of a request that `writes`, or can't (`redisFailure()`). A
   *  socket that lost a script (SCRIPT FLUSH) answers NOSCRIPT before running
   *  it, and the request goes once more. */
  private async dispatch(writes: RedisWrite, request: () => StoreRequest): Promise<unknown> {
    const client = this.commands
    if (!this.isReady) {
      // Redis can take minutes to load its data. The caller decides how long it waits.
      if (this.wasReady && client.status !== 'end') throw this.unreachable()
      // A failure here says it wrote nothing: it was never handed over.
      await this.nextReady()
    }
    let sent = request()
    try {
      return await sendRequest(client, sent).catch((error: unknown) => {
        if (!sent.lostScript(error)) throw error
        sent = request()
        return sendRequest(client, sent)
      })
    } catch (error) {
      throw redisFailure(error, client, sent.mayHaveRun(error) && writes)
    }
  }

  /** The backend's command client lives while `redis`, or another app client installed
   *  with it, does; a client installed after the last one ended gets a new one, as the
   *  old one's close may still be pending. A client that connects otherwise, with other
   *  credentials or TLS, replaces the ones installed before it. */
  holdFor(redis: RedisClient): void {
    if (this.holders.has(redis)) return
    if (!connectsAlike(this.source, redis)) this.connectWith(redis)
    else if (this.commandsEnded) {
      this.commands = this.makeCommandClient(redis)
      this.commandsEnded = false
    }
    const ended = () => {
      this.holders.delete(redis)
      if (this.holders.size > 0) return
      this.commands.disconnect()
      this.commandsEnded = true
    }
    this.holders.set(redis, ended)
    redis.once('end', ended)
  }

  /** Moves the backend's connections to ones made from `redis`. */
  private connectWith(redis: RedisClient): void {
    for (const [holder, ended] of this.holders) holder.off('end', ended)
    this.holders.clear()
    const previous = this.commands
    this.source = redis
    this.commands = this.makeCommandClient(redis)
    // QUIT lets the commands already sent get their replies; a client that
    // never connected has none.
    if (previous.status === 'wait') previous.disconnect()
    else if (!this.commandsEnded) previous.quit().catch(() => {})
    this.commandsEnded = false
    this.subscriptions.reconnect()
  }

  /** The backend's command client made from `redis`. On a Cluster, a failover
   *  gives a slot to a replica that may lack what the old master accepted, and
   *  a subscriber connection on another node isn't cut by it: once a refresh
   *  of the client's slot map shows a slot on another master, its
   *  subscriptions follow the move (`followMoves`). */
  private makeCommandClient(redis: RedisClient): RedisClient {
    const commands = createCommandClient(redis)
    this.lost.watch(commands)
    commands.on('ready', () => this.subscriptions.retryConnection())
    if (!isCluster(commands)) return commands
    /** Each slot's master at the last refresh that listed it. */
    const masters: (string | undefined)[] = []
    commands.on('refresh', () => {
      const moved = new Map<number, string>()
      commands.slots.forEach(([master], slot) => {
        const before = masters[slot]
        if (before !== undefined && before !== master) moved.set(slot, before)
        masters[slot] = master
      })
      if (moved.size === 0 || commands !== this.commands) return
      void this.subscriptions.followMoves(moved, (node) => formerMaster(commands, node))
    })
    return commands
  }

  /** Runs the script `command` for `input` once the command client is
   *  ready, or as a start read on `on`, a former master (`formerMaster`):
   *  its reply, as the command reads it. */
  async run<Input, Output>(command: RedisCommand<Input, Output>, input: Input, on?: RedisClient): Promise<Output> {
    const { keys, argv, message } = command.invoke(this.prefix, input)
    assert(command.numberOfKeys === null || command.numberOfKeys === keys.length)
    // EVAL and EVALSHA take the key count, then the keys, then the arguments.
    const args = [String(keys.length), ...keys, ...argv]
    const messages: OutgoingMessage[] = []
    if (message !== undefined) messages.push(message)
    const bytes = command.binaryReply === true
    if (on === undefined) {
      const reply = await this.dispatch(command.writes, () => new StoreRequest(command.script, args, bytes, messages))
      return command.parse(reply, input)
    }
    assert(command.formerScript !== undefined)
    const former = new StoreRequest(command.formerScript, args, bytes)
    return command.parse(await sendRequest(on, former), input)
  }

  /** Runs `command` once for each of `invocations`, in one call: what each answers, or its failure. */
  async runPacked(command: RedisCommand<never, unknown>, invocations: readonly Invocation[]): Promise<unknown[]> {
    const { packed, numberOfKeys } = command
    assert(packed !== undefined && numberOfKeys !== null)
    const keys: string[] = []
    const argv: (string | Buffer)[] = [String(numberOfKeys)]
    const messages: OutgoingMessage[] = []
    for (const invocation of invocations) {
      keys.push(...invocation.keys)
      argv.push(String(invocation.argv.length), ...invocation.argv)
      if (invocation.message !== undefined) messages.push(invocation.message)
    }
    const args = [String(keys.length), ...keys, ...argv]
    const client = this.commands
    const answers = list(await this.dispatch(command.writes, () => new StoreRequest(packed, args, false, messages)))
    return answers.map((answer) => {
      if (isReplyError(answer)) return redisFailure(answer, client, command.writes)
      return answer
    })
  }
}
