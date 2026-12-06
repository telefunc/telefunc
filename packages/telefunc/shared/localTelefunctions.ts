export { bindLocalTelefunctions, getLocalTelefunctions, noteServerChannelCreated, getServerChannelCount }

export type { RunInContext }

import { getGlobalObject } from '../utils/getGlobalObject.js'

type RunInContext = <T>(fn: () => T) => T
type LocalTelefunctions = {
  telefunctions: Record<string, Function>
  captureContext: () => RunInContext
}

const state = getGlobalObject('shared/localTelefunctions.ts', () => ({
  byClient: new WeakMap<object, LocalTelefunctions>(),
  serverChannelCount: 0,
}))

function bindLocalTelefunctions(
  client: object,
  telefunctions: Record<string, Function>,
  captureContext: () => RunInContext,
): void {
  state.byClient.set(client, { telefunctions, captureContext })
}

function getLocalTelefunctions(client: object): LocalTelefunctions | undefined {
  return state.byClient.get(client)
}

function noteServerChannelCreated(): void {
  state.serverChannelCount++
}

function getServerChannelCount(): number {
  return state.serverChannelCount
}
