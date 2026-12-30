export { Package }

import { createDeferred, type Deferred } from 'telefunc/__internal'
import { assert } from '../assert.js'
import type { Invocation, RedisCommand } from '../commands/commands.js'
import type { RedisConnection } from '../connection/RedisConnection.js'

type Packed = { invocation: Invocation; answer: Deferred<unknown> }

/** Messages of one key on their way to a Cluster in one call of their script (`packedLua()`): it
 *  takes them all, in order, or none. */
class Package {
  private command: RedisCommand<never, unknown> | null = null
  private readonly messages: Packed[] = []

  constructor(private readonly connection: RedisConnection) {}

  /** `RedisConnection.run()`, for a message that goes out with the others at `go()`. */
  async run<Input, Output>(command: RedisCommand<Input, Output>, input: Input): Promise<Output> {
    assert(this.command === null || this.command === command)
    const invocation = command.invoke(this.connection.prefix, input)
    this.command = command
    const answer = createDeferred<unknown>()
    this.messages.push({ invocation, answer })
    return command.parse(await answer.promise, input)
  }

  /** Once every message has its answer. */
  async go(): Promise<void> {
    if (this.command === null) return
    try {
      const answers = await this.connection.runPacked(
        this.command,
        this.messages.map(({ invocation }) => invocation),
      )
      for (const [i, { answer }] of this.messages.entries()) {
        const given = answers[i]
        if (given instanceof Error) answer.reject(given)
        else answer.resolve(given)
      }
    } catch (error) {
      for (const { answer } of this.messages) answer.reject(error)
    }
  }
}
