import { expect, it } from 'vitest'
import { SocketSender } from './SocketSender.js'
import { encode } from './frame.js'
import { TAG } from './tags.js'

function sender(copiesOnSend: boolean) {
  const messages: Uint8Array[] = []
  const copied: number[] = []
  const sender = new SocketSender({
    socket: { send: (message) => void messages.push(message), copiesOnSend },
    owner: { onRoom() {}, copied: (bytes) => void copied.push(bytes) },
    pingInterval: 5_000,
    gathersData: true,
  })
  const publish = (seq: number, bytes: number) => {
    const body = encode.publishBinary(new Uint8Array(bytes), { seq, timestamp: 0 })
    sender.send(encode.publishTo(1, seq))
    sender.send(body)
    return body
  }
  return { messages, copied, publish }
}

it("on a socket that copies what it is handed, sends a small publish body in its PUBLISH_TO's message, and one of WIRE_GATHER_BYTES alone", async () => {
  const { messages, copied, publish } = sender(true)
  publish(1, 100)
  publish(2, 100)
  await Promise.resolve()
  expect(messages).toHaveLength(1)
  expect(copied).toEqual([messages[0]!.byteLength])
  const large = publish(3, 20 * 1024)
  await Promise.resolve()
  expect(messages[1]![0]).toBe(TAG.PUBLISH_TO)
  expect(messages[2]).toBe(large)
})

it('on a socket that sends what it is handed uncopied, sends every publish body alone and uncopied', async () => {
  const { messages, copied, publish } = sender(false)
  const first = publish(1, 100)
  const second = publish(2, 100)
  await Promise.resolve()
  expect(messages).toHaveLength(4)
  expect(messages[0]![0]).toBe(TAG.PUBLISH_TO)
  expect(messages[1]).toBe(first)
  expect(messages[2]![0]).toBe(TAG.PUBLISH_TO)
  expect(messages[3]).toBe(second)
  expect(copied).toEqual([])
})
