export { bindLocalTelefunctions, getLocalTelefunctions }

import { getGlobalObject } from '../utils/getGlobalObject.js'

const { byClient } = getGlobalObject('shared/localTelefunctions.ts', () => ({
  byClient: new WeakMap<object, Record<string, Function>>(),
}))

function bindLocalTelefunctions(client: object, telefunctions: Record<string, Function>): void {
  byClient.set(client, telefunctions)
}

function getLocalTelefunctions(client: object): Record<string, Function> | undefined {
  return byClient.get(client)
}
