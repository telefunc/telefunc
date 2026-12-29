import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { getRoomPlane } from '../../backend/plane.js'
import { RoomModel } from '../../shared/RoomModel.js'
import { decodePresenceRelay } from './lanes.js'
import { PresenceExchange } from './PresenceExchange.js'

function openExchange(): PresenceExchange {
  const owner = { onMemberLeft() {}, onMemberMeta() {} }
  const model = new RoomModel({ roomId: 'lobby', meta: [], seed: [], metaSeq: 0, owner })
  return new PresenceExchange({ incarnation: { id: 'lobby', inc: 'first' }, model, instance: 'here' })
}

describe('PresenceExchange', () => {
  beforeEach(() => {
    vi.useFakeTimers()
  })
  afterEach(() => {
    vi.useRealTimers()
    vi.restoreAllMocks()
  })

  it('relays what a member has after a relay of it failed, as the backend may run that one last', async () => {
    const relayed: unknown[] = []
    let failFirst = (_error: Error) => {}
    vi.spyOn(getRoomPlane(), 'relay').mockImplementation((_roomId, _inc, payload) => {
      relayed.push(...decodePresenceRelay(payload).entries)
      if (relayed.length > 1) return Promise.resolve()
      return new Promise((_resolve, reject) => (failFirst = reject))
    })
    const exchange = openExchange()
    exchange.set('ana', 'at the door')
    await vi.advanceTimersByTimeAsync(100)
    exchange.set('ana', 'at the desk')
    await vi.advanceTimersByTimeAsync(100)
    failFirst(new Error('connection lost'))
    await vi.advanceTimersByTimeAsync(5_000)
    expect(relayed).toEqual([
      ['ana', 'at the door'],
      ['ana', 'at the desk'],
      ['ana', 'at the desk'],
    ])
  })
})
