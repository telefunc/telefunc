export { LostConnections }

import type { Redis } from 'ioredis'
import { isCluster, isReplyError, type RedisClient } from './ioredis.js'

/** A connection as its node knows it: ids start again with each run of a node. */
type NodeConnection = { address: string; run: string; id: string }

/** How many lost connections are remembered: Redis is long done with an older one. */
const REMEMBERED = 16

/**
 * The connections a command client lost. Redis runs what one sent before it was cut even
 * after the client is back on a new one, so whether a command ran is only settled once Redis
 * ended the old connection.
 */
class LostConnections {
  private lost: NodeConnection[] = []

  watch(client: RedisClient): void {
    if (isCluster(client)) client.on('+node', (node: Redis) => this.watchNode(node))
    else this.watchNode(client)
  }

  /** Has Redis end them, with what it didn't run yet, told on `client`. Rejects where that is cut too. */
  async end(client: RedisClient): Promise<void> {
    if (this.lost.length === 0) return
    const lost = this.lost
    this.lost = []
    const nodes = nodesOf(client)
    await Promise.all(lost.map((connection) => this.endOne(nodes, connection)))
  }

  private watchNode(node: Redis): void {
    let open: Promise<NodeConnection | null> | null = null
    node.on('ready', () => {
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

  private async endOne(nodes: readonly Redis[], connection: NodeConnection): Promise<void> {
    const node = nodes.find((node) => nodeAddress(node) === connection.address)
    // Its node left the Cluster.
    if (node === undefined) return
    // A node that is still away may have what it sent, and none of our looks reach it.
    if (node.status !== 'ready') {
      this.lost.push(connection)
      return
    }
    try {
      if ((await runOf(node)) === connection.run) await node.call('CLIENT', 'KILL', 'ID', connection.id)
    } catch (error) {
      // A refusal, as by the user's ACL, stands.
      if (isReplyError(error)) return
      this.lost.push(connection)
      throw error
    }
  }
}

function nodesOf(client: RedisClient): Redis[] {
  if (isCluster(client)) return client.nodes('all')
  return [client]
}

/** Null where the node doesn't say, or was lost before it did. */
async function connectionOf(node: Redis): Promise<NodeConnection | null> {
  try {
    const [run, id] = await Promise.all([runOf(node), node.call('CLIENT', 'ID')])
    return { address: nodeAddress(node), run, id: String(id) }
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

function nodeAddress({ options }: Redis): string {
  return `${options.host}:${options.port}`
}
