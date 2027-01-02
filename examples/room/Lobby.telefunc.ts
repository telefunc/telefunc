import { Room } from '@telefunc/room'

export async function onGetLobby() {
  const room = await Room.getOrCreate<{}, { name: string }, { text: string }>('lobby')
  Room.allow(room, { join: true, publish: true, meta: true })
  return room
}
