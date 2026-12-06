export { bindLocalTelefunctions, getLocalTelefunctionInvoker, markServerChannelCreated, hasServerChannel }

export type { LocalTelefunctionCall }

import { getGlobalObject } from '../utils/getGlobalObject.js'

type LocalTelefunctionCall = {
  telefunctionName: string
  telefuncFilePath: string
  args: unknown[]
  headers: Record<string, string> | undefined
  controller: AbortController
  externalSignal: AbortSignal | undefined
}
type LocalTelefunctionInvoker = (call: LocalTelefunctionCall) => Promise<unknown>

const state = getGlobalObject('shared/localTelefunctions.ts', () => ({
  invokers: new WeakMap<object, LocalTelefunctionInvoker>(),
  hasServerChannel: false,
}))

function bindLocalTelefunctions(client: object, invoke: LocalTelefunctionInvoker): void {
  state.invokers.set(client, invoke)
}

function getLocalTelefunctionInvoker(client: object): LocalTelefunctionInvoker | undefined {
  return state.invokers.get(client)
}

function markServerChannelCreated(): void {
  state.hasServerChannel = true
}

function hasServerChannel(): boolean {
  return state.hasServerChannel
}
