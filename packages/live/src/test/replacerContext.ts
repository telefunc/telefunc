import type { ServerReplacerContext } from 'telefunc'
import { LaterCheck } from 'telefunc/__internal'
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
    answerCall: unused,
    createBroadcastChannel: unused,
    sendStream: unused,
    later: new LaterCheck({ telefunctionName: 'onLoad', telefuncFilePath: '/Page.telefunc.ts' }),
    responseState: unused,
    page: 'the page',
    maxFrameBytes: undefined,
    isRoot,
  }
  return { context, createChannel }
}
