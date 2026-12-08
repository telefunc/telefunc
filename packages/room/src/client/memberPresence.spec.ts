import { expect, it } from 'vitest'
import { ProtocolViolationError } from 'telefunc/__internal'
import { pageRoom } from '../test/pageRoom.js'
import { decodeRoomWantParts } from '../server/requests.js'
import { assert } from '../utils/assert.js'
import type { PresenceEntry } from '../shared/protocol.js'

const ALICE = '00000000-0000-4000-8000-00000000000a'
const BOB = '00000000-0000-4000-8000-00000000000b'

const settled = () => new Promise((resolve) => setTimeout(resolve, 0))
const at = (n: number) => JSON.stringify({ n })

/** A page's room of Alice and Bob, with whose presence it declares it wants, as the server reads it. */
function presenceRoom() {
  const { room, deliver, wantParts } = pageRoom({ [ALICE]: 1, [BOB]: 2 })
  const participant = (id: string) => {
    const remote = room.getParticipant(id)
    assert(remote)
    return remote
  }
  return {
    room,
    participant,
    wanted: () => decodeRoomWantParts(wantParts()).presence,
    tell: (entries: PresenceEntry[], all?: true) =>
      deliver(all ? { __r: 'presence', entries, all } : { __r: 'presence', entries }),
    /** What the page holds of `id`'s presence, as a new listener is shown it first. */
    held: (id: string) =>
      new Promise((resolve) => {
        const stop = participant(id).onPresence((state) => {
          stop()
          resolve(state)
        })
      }),
  }
}

it("wants the presence of the participants it listens to alone, and forgets one's once it stops", async () => {
  const { participant, wanted, tell, held } = presenceRoom()
  const bob: unknown[] = []
  const stopBob = participant(BOB).onPresence((state) => bob.push(state))
  await settled()
  const watching = wanted()
  tell(
    [
      [ALICE, at(1)],
      [BOB, at(2)],
    ],
    true,
  )
  await settled()
  tell([
    [ALICE, at(3)],
    [BOB, at(4)],
  ])
  await settled()
  const alice = await held(ALICE)
  stopBob()
  await settled()
  expect({ watching, bob, alice, stopped: wanted(), bobAfter: await held(BOB) }).toEqual({
    watching: { all: false, members: new Set([BOB]) },
    bob: [null, { n: 2 }, { n: 4 }],
    alice: null,
    stopped: null,
    bobAfter: null,
  })
})

it("drops a participant's presence sent before the page stopped listening to it, and keeps the others'", async () => {
  const { participant, wanted, tell, held } = presenceRoom()
  const stopAlice = participant(ALICE).onPresence(() => {})
  const bob: unknown[] = []
  participant(BOB).onPresence((state) => bob.push(state))
  await settled()
  const both = wanted()
  tell(
    [
      [ALICE, at(1)],
      [BOB, at(2)],
    ],
    true,
  )
  await settled()
  stopAlice()
  await settled()
  const bobAlone = wanted()
  tell([
    [ALICE, at(3)],
    [BOB, at(4)],
  ])
  await settled()
  expect({ both, bobAlone, bob, alice: await held(ALICE) }).toEqual({
    both: { all: false, members: new Set([ALICE, BOB]) },
    bobAlone: { all: false, members: new Set([BOB]) },
    bob: [null, { n: 2 }, { n: 4 }],
    alice: null,
  })
})

it("keeps a participant's presence live through a room-wide listener that came and went, and forgets the others'", async () => {
  const { room, participant, wanted, tell, held } = presenceRoom()
  const bob: unknown[] = []
  participant(BOB).onPresence((state) => bob.push(state))
  let shown: unknown[] = []
  const stopRoom = room.onPresence((presence) => {
    shown = presence.map(({ participant, state }) => [participant.id, state])
  })
  await settled()
  const roomWide = wanted()
  tell(
    [
      [ALICE, at(1)],
      [BOB, at(2)],
    ],
    true,
  )
  await settled()
  const whileRoomWide = shown
  stopRoom()
  await settled()
  const bobAlone = wanted()
  tell([[BOB, at(3)]])
  await settled()
  expect({ roomWide, whileRoomWide, bobAlone, bob, alice: await held(ALICE) }).toEqual({
    roomWide: { all: true, members: new Set() },
    whileRoomWide: [
      [ALICE, { n: 1 }],
      [BOB, { n: 2 }],
    ],
    bobAlone: { all: false, members: new Set([BOB]) },
    bob: [null, { n: 2 }, { n: 3 }],
    alice: null,
  })
})

it("wants every participant's presence once a page swaps a participant's listener for a room-wide one in one task", async () => {
  const { room, participant, wanted } = presenceRoom()
  const stopBob = participant(BOB).onPresence(() => {})
  await settled()
  stopBob()
  room.onPresence(() => {})
  await settled()
  expect(wanted()).toEqual({ all: true, members: new Set() })
})

it('ends the connection of a page whose presence want the client library never sends', () => {
  for (const presence of [false, [], BOB, [7], ['bob'], { [BOB]: true }]) {
    expect(() => decodeRoomWantParts({ members: [], tracks: [], presence }), JSON.stringify(presence)).toThrow(
      ProtocolViolationError,
    )
  }
})
