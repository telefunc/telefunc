import { expect, it } from 'vitest'
import { createRequestContext } from '../context/requestContext.js'
import type { ValueShields } from '../shield.js'
import { getChannelMux } from '../../../wire-protocol/channel/server/ChannelMux.js'
import { ServerBroadcast } from '../../../wire-protocol/channel/server/ServerBroadcast.js'
import { serializeTelefunctionResult } from './serializeTelefunctionResult.js'

it.each(['open', 'aborted'])(
  'keeps a BroadcastChannel with its original call when an %s call returns it again',
  (call) => {
    const broadcast = new ServerBroadcast({ key: 'shared-mistake' })
    const mux = getChannelMux()
    const valueShields: ValueShields = new WeakMap([[broadcast, { data: [] }]])
    const run = (session: string, signal?: AbortSignal, shields?: ValueShields) =>
      serializeTelefunctionResult({
        telefunctionName: 'onChat',
        telefuncFilePath: '/chat.telefunc.ts',
        context: {},
        requestContext: createRequestContext(
          new Request(`http://localhost/_telefunc?session=${session}`, { method: 'POST', signal }),
        ),
        streamTransport: 'binary-inline',
        useNodeStream: false,
        serverConfig: { log: { shieldErrors: { dev: false, prod: false } } },
        telefunctionReturn: broadcast,
        telefunctionAborted: false,
        valueShields: shields,
      })

    run('first', undefined, valueShields)
    try {
      const originalShield = broadcast._publishShield
      expect(originalShield).toBeTypeOf('function')
      expect(() => run('second', call === 'aborted' ? AbortSignal.abort() : undefined)).toThrow(/\[Wrong Usage\]/)
      expect(mux['channels'].get(broadcast.id)?.session).toBe('first')
      expect(broadcast.isClosed).toBe(false)
      expect(broadcast._publishShield).toBe(originalShield)
    } finally {
      if (!broadcast.isClosed) broadcast._end._onPeerGone(new Error('Page left'))
      else if (mux['channels'].has(broadcast.id)) mux.letGoEnded(broadcast.id)
    }
  },
)
