// Channel types checked by `pnpm run test:types` and never run.

export { serverSendTypes, pageSendTypes, channelIdTypes, functionTypes, schemaTypes }

import { expectTypeOf } from 'vitest'
import { BroadcastChannel, Channel, shield, type ClientChannel } from 'telefunc'

/** A generic helper forwards its data to an untyped channel, and a typed channel refuses bytes. */
function serverSendTypes(channel: Channel, chat: Channel<never, { text: string }>) {
  function relay<T>(data: T) {
    return channel.send(data)
  }
  function relayText<T extends { text: string }>(data: T) {
    return channel.send(data)
  }
  void relay(1)
  void relayText({ text: 'x' })
  // @ts-expect-error
  void chat.send(new Uint8Array(1))
}

/** A lossy send on the page is `Promise<void>` on any channel, and takes no `ack: true`. */
function pageSendTypes(page: ClientChannel<string, never, true>) {
  expectTypeOf(page.send('x', { lossy: true })).toEqualTypeOf<Promise<void>>()
  expectTypeOf(page.sendBinary(new Uint8Array(1), { lossy: true, ack: false })).toEqualTypeOf<Promise<void>>()
  const opts = { lossy: true } as const
  expectTypeOf(page.send('x', opts)).toEqualTypeOf<Promise<void>>()
  // @ts-expect-error
  void page.sendBinary(new Uint8Array(1), { lossy: true, ack: true })
}

function channelIdTypes(id: string, ack: boolean) {
  expectTypeOf(new Channel({ id })).toEqualTypeOf<Channel>()
  expectTypeOf(new Channel({ id, ack: false })).toEqualTypeOf<Channel>()
  expectTypeOf(new Channel({ id, ack: true })).toEqualTypeOf<Channel<unknown, unknown, true>>()
  expectTypeOf(new Channel({ id, ack })).toEqualTypeOf<Channel>()
  // @ts-expect-error An id is a string.
  new Channel({ id: 123 })
}

/** Typed by functions: a send gives what the page's listener answers, and a listener gets what the page sends. */
function functionTypes() {
  const channel = new Channel<(msg: string) => undefined, (msg: number) => Promise<void>>({ ack: true })
  // @ts-expect-error The page sends strings.
  void channel.client.send(1)
  // @ts-expect-error The server sends numbers.
  void channel.send('x')
  expectTypeOf(channel.send(1)).toEqualTypeOf<Promise<void>>()
  channel.listen((msg) => {
    expectTypeOf(msg).toEqualTypeOf<string>()
    return undefined
  })
  const oneWay = new Channel<never, (msg: string) => void>()
  expectTypeOf(oneWay.send('hello', { ack: true })).toEqualTypeOf<Promise<void>>()
}

function schemaTypes() {
  const { string, number } = shield.type
  const message = { text: string, author: shield.type.optional(string) }
  const notices = new BroadcastChannel({ key: 'notices', schema: { message } })
  void notices.publish({ text: 'hello' })
  // @ts-expect-error The schema requires a string.
  void notices.publish({ text: 1 })
  // @ts-expect-error The schema must match the declared type.
  new BroadcastChannel<number>({ key: 'notices', schema: { message: string } })
  const channel = new Channel({ ack: true, schema: { fromPage: string, fromServer: { id: number } } })
  expectTypeOf(channel.send({ id: 1 })).toEqualTypeOf<Promise<unknown>>()
  expectTypeOf(channel.client.send('x')).toEqualTypeOf<Promise<unknown>>()
  // @ts-expect-error The page sends strings.
  void channel.client.send(1)
  // @ts-expect-error The server sends a numeric id.
  void channel.send({ id: 'x' })
  // @ts-expect-error A function's schema must fit its message.
  new Channel<(text: string) => boolean>({ schema: { fromPage: number } })
}
