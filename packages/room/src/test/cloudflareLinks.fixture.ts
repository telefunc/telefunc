export { testLinks }

import type { TelefuncExtensionNamespace } from 'telefunc/__internal'
// Match the built Telefunc instance that classifies the link's retry errors.
import { Links } from '../../../telefunc/dist/wire-protocol/adapter/cloudflare/linkQueue.js'

function testLinks(namespace: TelefuncExtensionNamespace): Links {
  return new Links(({ name, hint }) => {
    const peer = namespace.get(namespace.idFromName(name), { locationHint: hint })
    return {
      ...peer,
      telefuncLink: () => ({
        async take(frame) {
          if (frame.kind !== 'call') throw new Error('The fixture only serves Room calls')
          return peer.telefuncDurableObjectCall(frame.extension, frame.method, frame.args)
        },
        [Symbol.dispose]() {},
      }),
    }
  })
}
