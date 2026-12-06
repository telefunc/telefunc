export { useData }

import { useAsync } from 'react-streaming'
import { useRef, useSyncExternalStore } from 'react'
import { assertUsage } from '../../utils/assert.js'
import { isCallable } from '../../utils/isCallable.js'
import { getClientCallerMeta, type ClientRenderConfig } from '../../client/createClient.js'

const MAX_LOCAL_CLIENT_IDS = 256
const localClientIds = new WeakMap<typeof globalThis.fetch, Map<string, number>>()
let nextClientId = 0

function useData<Telefunction extends (...args: any[]) => any>(
  telefunction: Telefunction,
  ...args: Parameters<Telefunction>
): Awaited<ReturnType<Telefunction>> {
  assertUsage(isCallable(telefunction), '`useData(fn)`: argument `fn` should be a function')
  let telefunctionKey = (telefunction as any)._key as string
  const fnName = telefunction.name
  assertUsage(
    telefunctionKey,
    `The function \`${fnName || 'fn'}\` passed to \`useData(${fnName ? '' : 'fn'})\` isn't a telefunction`,
  )

  const isHydrating = useSyncExternalStore(subscribeNoop, getFalse, getTrue)
  const adopted = useRef<ClientRenderConfig | undefined>(undefined)
  const active = useRef<{ config: ClientRenderConfig; id: number } | undefined>(undefined)
  const meta = getClientCallerMeta(telefunction)
  if (meta) {
    const config = meta.readConfig()
    telefunctionKey = `telefunc:client:${meta.prop}`
    if (isHydrating) {
      adopted.current = config
    } else if (!sameConfig(adopted.current, config)) {
      if (!active.current || !sameConfig(active.current.config, config)) {
        active.current = { config, id: getLocalClientId(config) }
      }
      telefunctionKey += `@${active.current.id}`
    }
  }

  return useAsync([telefunctionKey, ...args], () => telefunction(...args))
}

function sameConfig(a: ClientRenderConfig | undefined, b: ClientRenderConfig): boolean {
  return !!a && a.fetch === b.fetch && a.url === b.url && a.canonicalHeaders === b.canonicalHeaders
}

function getLocalClientId({ url, canonicalHeaders, fetch }: ClientRenderConfig): number {
  let ids = localClientIds.get(fetch)
  if (!ids) localClientIds.set(fetch, (ids = new Map()))
  const key = JSON.stringify([url, canonicalHeaders])
  const existing = ids.get(key)
  if (existing !== undefined) {
    ids.delete(key)
    ids.set(key, existing)
    return existing
  }
  const id = ++nextClientId
  ids.set(key, id)
  if (ids.size > MAX_LOCAL_CLIENT_IDS) {
    const oldest = ids.keys().next()
    if (!oldest.done) ids.delete(oldest.value)
  }
  return id
}

function subscribeNoop(): () => void {
  return () => {}
}
function getFalse() {
  return false
}
function getTrue() {
  return true
}
