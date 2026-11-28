export { testLinks }

import { Links, type TelefuncExtensionNamespace } from 'telefunc/__internal'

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
