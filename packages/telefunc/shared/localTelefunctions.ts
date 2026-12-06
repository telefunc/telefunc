export { bindLocalTelefunctions, getLocalTelefunctions, noteServerChannelCreated, getServerChannelCount }

import { getGlobalObject } from '../utils/getGlobalObject.js'

const state = getGlobalObject('shared/localTelefunctions.ts', () => ({
  byClient: new WeakMap<object, Record<string, Function>>(),
  serverChannelCount: 0,
}))

function bindLocalTelefunctions(client: object, telefunctions: Record<string, Function>): void {
  state.byClient.set(client, telefunctions)
}

function getLocalTelefunctions(client: object): Record<string, Function> | undefined {
  return state.byClient.get(client)
}

function noteServerChannelCreated(): void {
  state.serverChannelCount++
}

function getServerChannelCount(): number {
  return state.serverChannelCount
}
