export { testLinks }

import type { TelefuncExtensionNamespace } from 'telefunc/__internal'
// Match the built Telefunc instance that classifies the link's retry errors.
import { Links } from '../../../telefunc/dist/wire-protocol/adapter/cloudflare/Links.js'
import { carriedError } from '../../../telefunc/dist/wire-protocol/adapter/cloudflare/transientRetry.js'

function testLinks(namespace: TelefuncExtensionNamespace): Links {
  return new Links(({ name, hint }) => {
    const peer = namespace.get(namespace.idFromName(name), { locationHint: hint })
    return {
      ...peer,
      telefuncLink: () => ({
        // As `LinkEnd` takes them.
        async take(frames) {
          const outcomes = await Promise.allSettled(
            frames.map(async (frame) => {
              if (frame.kind !== 'call') throw new Error('The fixture only serves Room calls')
              return peer.telefuncDurableObjectCall(frame.extension, frame.method, frame.args)
            }),
          )
          return outcomes.map((outcome) =>
            outcome.status === 'fulfilled'
              ? { ok: true, value: outcome.value }
              : { ok: false, error: carriedError(outcome.reason) },
          )
        },
        [Symbol.dispose]() {},
      }),
    }
  })
}
