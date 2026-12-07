// A lossy publish that the Cloudflare backend's link dropped with nothing newer to send throws. On the memory store, with
// the binary lane's commit answered so.
import { afterEach, describe, expect, it, onTestFinished, vi } from 'vitest'
import { MemoryRoomDriver } from '../backend/MemoryRoomDriver.js'
import type { CommitResult } from '../backend/contract.js'
import { Room } from '../index.js'

afterEach(() => vi.restoreAllMocks())

async function publishAnswered(answer: CommitResult) {
  const room = await Room.create(`lossy-publish-${crypto.randomUUID()}`)
  onTestFinished(() => Room.close(room.id))
  const hooks: number[] = []
  Room.guard(room, { onAfterPublish: (_from, _payload, { seq }) => void hooks.push(seq) })
  const camera = await room.join()
  const commit = MemoryRoomDriver.prototype.commitLane
  vi.spyOn(MemoryRoomDriver.prototype, 'commitLane').mockImplementation(function (this: MemoryRoomDriver, ...args) {
    return args[0].lane.kind === 'binary' ? Promise.resolve(answer) : commit.apply(this, args)
  })
  const receipt = await camera.publishBinary(Uint8Array.of(1), { track: 'camera', lossy: true }).catch((error) => error)
  return { receipt, hooks }
}

describe('a lossy Room publish', () => {
  it('dropped with nothing newer to send throws PUBLISH_DROPPED, and runs no after-hook', async () => {
    const { receipt, hooks } = await publishAnswered({ kind: 'dropped' })
    expect({ code: receipt.code, hooks }).toEqual({ code: 'PUBLISH_DROPPED', hooks: [] })
  })
})
