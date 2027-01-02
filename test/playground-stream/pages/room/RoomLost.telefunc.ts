export { onRoomToLoseFrom, onLoseLeave, onLoseLastLeave, onLoseMeta, onLoseClose }

import { Room, type LocalParticipant } from '@telefunc/room'
import { allowAll } from '../../allow-all'
import { addBackendFault } from '../../failing-backend'
import { entryOf, present } from '../../../checked'

// The server's members, kept until their room's test ends.
const members = new Map<string, LocalParticipant[]>()

async function onRoomToLoseFrom(roomId: string) {
  await Room.create(roomId)
  members.set(roomId, [await Room.join(roomId, { meta: { name: 'Stays' } })])
  return allowAll(present(await Room.get(roomId), 'the room'))
}

/** The store drops the next message on the room's lanes. */
function loseNext(roomId: string) {
  addBackendFault({ op: 'deliver', roomId })
}

async function onLoseLastLeave(roomId: string) {
  const [stays] = entryOf(members, roomId)
  loseNext(roomId)
  // A removal, unlike the member's own leave(), reaches this server's view only through the control lane.
  await Room.removeParticipant(roomId, { id: present(stays, 'the member that stays').id })
}

async function onLoseLeave(roomId: string) {
  await onLoseLastLeave(roomId)
  entryOf(members, roomId).push(await Room.join(roomId, { meta: { name: 'Next' } }))
}

async function onLoseMeta(roomId: string) {
  loseNext(roomId)
  await Room.updateMeta(roomId, { lost: 1 })
  await Room.updateMeta(roomId, { next: 2 })
}

async function onLoseClose(roomId: string) {
  loseNext(roomId)
  await Room.close(roomId)
}
