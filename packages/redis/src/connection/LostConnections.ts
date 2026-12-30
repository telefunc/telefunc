export { LostConnections }

import type { Redis } from 'ioredis'
import { isCluster, isReplyError, nodeAddress, type RedisClient } from './ioredis.js'

/** A connection as its node knows it: ids start again with each run of a node. */
type NodeConnection = {
  address: string
  run: string
  id: string
  /** Settles once it is ended, null while nobody does. */
  ending: Promise<void> | null
}

/** How many lost connections are remembered: Redis is long done with an older one. */
const REMEMBERED = 16

/**
 * The connections a command client lost. Redis runs what one sent before it was cut even
 * after the client is back on a new one, so whether a command ran is only settled once Redis
 * ended the old connection.
 */
class LostConnections {
  private lost: NodeConnection[] = []

  get none(): boolean {
    return this.lost.length === 0
  }

  watch(client: RedisClient): void {
    if (isCluster(client)) client.on('+node', (node: Redis) => this.watchNode(node))
    else this.watchNode(client)
  }

  /** Has `node` end those it had, with what it didn't run yet. Rejects where it is lost too. */
  async end(node: Redis): Promise<void> {
    const address = nodeAddress(node.options)
    const ending: Promise<void>[] = []
    for (const lost of this.lost) {
      if (lost.address === address) ending.push((lost.ending ??= this.endOne(node, lost)))
    }
    await Promise.all(ending)
  }

  private watchNode(node: Redis): void {
    let open: Promise<NodeConnection | null> | null = null
    // Asked before `ready`, so before any command it could lose.
    node.on('connect', () => {
      open = connectionOf(node)
    })
    node.on('close', () => {
      if (open !== null) void this.remember(open)
      open = null
    })
  }

  private async remember(open: Promise<NodeConnection | null>): Promise<void> {
    const connection = await open
    if (connection === null) return
    this.lost.push(connection)
    if (this.lost.length > REMEMBERED) this.lost.shift()
  }

  private async endOne(node: Redis, lost: NodeConnection): Promise<void> {
    try {
      if ((await runOf(node)) === lost.run) await node.call('CLIENT', 'KILL', 'ID', lost.id)
    } catch (error) {
      // A refusal, as by the user's ACL, stands.
      if (!isReplyError(error)) {
        lost.ending = null
        throw error
      }
    }
    this.lost = this.lost.filter((other) => other !== lost)
  }
}

/** Null where the node doesn't say, or was lost before it did. */
async function connectionOf(node: Redis): Promise<NodeConnection | null> {
  try {
    const [run, id] = await Promise.all([runOf(node), node.call('CLIENT', 'ID')])
    return { address: nodeAddress(node.options), run, id: String(id), ending: null }
  } catch {
    return null
  }
}

async function runOf(node: Redis): Promise<string> {
  const info = await node.info('server')
  const run = /^run_id:(\w+)/m.exec(info)?.[1]
  if (run === undefined) throw new Error('INFO names no run_id')
  return run
}
