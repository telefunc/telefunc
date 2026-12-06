export { useData }

import { useAsync } from 'react-streaming'
import { stringify } from '@brillout/json-serializer/stringify'
import { useEffect, useId, useRef, useSyncExternalStore } from 'react'
import { assertUsage } from '../../utils/assert.js'
import { isCallable } from '../../utils/isCallable.js'
import { getGlobalObject } from '../../utils/getGlobalObject.js'
import { getClientCallerMeta, type ClientRenderConfig } from '../../client/createClient.js'

const CACHE_LIMIT = 256
const globalObject = getGlobalObject('shared/react-streaming/useData.ts', () => ({
  localClientIds: new Map<string, number>(),
  nextClientId: 0,
  hydratedSlots: new Map<string, string>(),
}))
const { localClientIds, hydratedSlots } = globalObject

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
  const slotId = useId()
  const adopted = useRef<{ config: ClientRenderConfig; callKey?: string; slotId?: string } | undefined>(undefined)
  const active = useRef<{ config: ClientRenderConfig; id: number } | undefined>(undefined)
  const meta = getClientCallerMeta(telefunction)
  let callKey: string | undefined
  if (meta) {
    const config = meta.readConfig()
    telefunctionKey = `telefunc:client:${meta.prop}`
    // React gives a recovered Suspense boundary a new ID; match the request that started during hydration.
    if (typeof window !== 'undefined' && (isHydrating || (!adopted.current && hydratedSlots.size > 0))) {
      callKey = stringify([config.url, config.canonicalHeaders, telefunctionKey, ...args], { sortObjectKeys: true })
    }
    const hydratedSlot = callKey === undefined ? undefined : hydratedSlots.get(callKey)
    if (isHydrating || (!adopted.current && hydratedSlot !== undefined)) {
      adopted.current = { config, callKey, slotId: hydratedSlot ?? slotId }
    }
    if (!sameConfig(adopted.current?.config, config)) {
      if (!active.current || !sameConfig(active.current.config, config)) {
        active.current = { config, id: getLocalClientId(config) }
      }
      telefunctionKey += `@${active.current.id}`
    }
  }

  useEffect(() => {
    const hydration = adopted.current
    if (hydration?.callKey !== undefined && hydratedSlots.get(hydration.callKey) === hydration.slotId) {
      hydratedSlots.delete(hydration.callKey)
    }
  }, [slotId])

  return useAsync([telefunctionKey, ...args], () => {
    if (isHydrating && callKey !== undefined) remember(hydratedSlots, callKey, slotId)
    return telefunction(...args)
  })
}

function sameConfig(a: ClientRenderConfig | undefined, b: ClientRenderConfig): boolean {
  return !!a && a.url === b.url && a.canonicalHeaders === b.canonicalHeaders
}

function getLocalClientId({ url, canonicalHeaders }: ClientRenderConfig): number {
  const key = JSON.stringify([url, canonicalHeaders])
  const id = localClientIds.get(key) ?? ++globalObject.nextClientId
  remember(localClientIds, key, id)
  return id
}

function remember<T>(entries: Map<string, T>, key: string, value: T): void {
  entries.delete(key)
  entries.set(key, value)
  if (entries.size > CACHE_LIMIT) {
    const oldest = entries.keys().next()
    if (!oldest.done) entries.delete(oldest.value)
  }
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
