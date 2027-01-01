import type { ServerReplacerContext } from 'telefunc'
import { ValueShield } from 'telefunc/__internal'
import { vi } from 'vitest'

/** A response's context for a replacer that must refuse its value before it opens a channel: each member throws, and
 *  `createChannel` is a mock telling whether it was called. */
export function refusingContext(isRoot: boolean) {
  const unused = (): never => {
    throw new Error('The replacer used its context')
  }
  const createChannel = vi.fn(unused)
  const context: ServerReplacerContext = {
    createChannel,
    registerChannel: unused,
    serializeAnswer: unused,
    createBroadcastChannel: unused,
    sendStream: unused,
    shield: new ValueShield({ telefunctionName: 'onLoad', telefuncFilePath: '/Page.telefunc.ts' }),
    responseState: unused,
    page: 'the page',
    maxFrameBytes: 1024 * 1024,
    isRoot,
  }
  return { context, createChannel }
}
