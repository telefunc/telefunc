import type { ServerReplacerContext } from 'telefunc'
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
    validators: new Map(),
    shieldCtx: {
      telefunctionName: 'onLoad',
      telefuncFilePath: '/Page.telefunc.ts',
      shieldErrors: { dev: false, prod: false },
    },
    responseState: unused,
    page: 'the page',
    maxFrameBytes: 1024 * 1024,
    isRoot,
  }
  return { context, createChannel }
}
