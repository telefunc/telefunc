export { useTelefuncContext }
export { TelefuncSSR }

import { createContext, useContext, createElement, type ReactNode } from 'react'
import type { Telefunc } from '../../node/server/context/TelefuncNamespace.js'
import { assertUsage } from '../../utils/assert.js'
import { isObject } from '../../utils/isObject.js'
import { getGlobalObject } from '../../utils/getGlobalObject.js'

// Shared so a provider and a hook from two installed copies of telefunc meet.
const { TelefuncReactContext } = getGlobalObject('node/react-streaming/useTelefuncContext.ts', () => ({
  TelefuncReactContext: createContext<null | Telefunc.Context>(null),
}))

function TelefuncSSR({
  context,
  children,
}: {
  context?: Telefunc.Context
  // Using type `unknown` instead of type `ReactNode` in order to avoid mismatch when user has a different @types/react version.
  children: unknown
}) {
  assertUsage(
    context === undefined || isObject(context),
    '[<TelefuncSSR context={context}/>] context should be an object',
  )
  const { Provider } = TelefuncReactContext
  return createElement(Provider, { value: context ?? null, children: children as ReactNode })
}

function useTelefuncContext() {
  const context = useContext(TelefuncReactContext)
  return context
}
