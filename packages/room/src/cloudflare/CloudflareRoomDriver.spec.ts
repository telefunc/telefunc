import { expect, it } from 'vitest'
import { RoomPlane } from '../backend/RoomPlane.js'
import { CloudflareRoomDriver } from './CloudflareRoomDriver.js'

it('waits for the Durable Object to answer a room lookup', async () => {
  let away = true
  const stub = {
    async telefuncDurableObjectCall() {
      if (away) {
        away = false
        throw Object.assign(new Error('Network connection lost.'), { retryable: true })
      }
      return null
    },
  }
  const driver = new CloudflareRoomDriver({
    getNamespace: () => ({ get: () => stub, idFromName: (name) => name }),
    locationFallback: 'weur',
    openLinks() {
      throw new Error('A lookup outside a session needs no link')
    },
  })
  const plane = new RoomPlane({ driver })
  expect(await plane.call((store) => store.reads.readHead('chat'))).toBeNull()
})
