// A lossy publish answers as the Cloudflare backend's link answers its commit: one that a newer publish replaced on its
// way has the newer one's receipt, and one dropped with nothing newer to send throws. On the memory store, with the
// binary lane's commit answered so.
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
  return { room, receipt, hooks }
}

describe('a lossy Room publish', () => {
  it("that a newer one replaced answers with the newer one's receipt, and runs no after-hook", async () => {
    const { room, receipt, hooks } = await publishAnswered({
      kind: 'replaced',
      by: { kind: 'accepted', seq: 7, timestamp: 70 },
    })
    expect({ receipt, hooks }).toEqual({ receipt: { key: room.id, seq: 7, timestamp: 70 }, hooks: [] })
  })

  it('dropped with nothing newer to send throws PUBLISH_DROPPED, and runs no after-hook', async () => {
    const { receipt, hooks } = await publishAnswered({ kind: 'dropped' })
    expect({ code: receipt.code, hooks }).toEqual({ code: 'PUBLISH_DROPPED', hooks: [] })
  })
})
