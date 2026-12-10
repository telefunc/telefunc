import { expect, test } from 'vitest'
import { getRawContext, restoreContext, type Context } from './context.js'
import { PROVIDED_CONTEXT, WITHHELD_CONTEXT, provideTelefuncContext, withoutContext } from './getContext.js'

/** An adapter's own key, as Cloudflare's session scope sets one around the requests it serves. */
const SESSION = Symbol('session')

type Scope = (fn: () => Context | null) => Context | null
const provides: Scope = (fn) => restoreContext({ [SESSION]: 'session', [PROVIDED_CONTEXT]: { user: 'alice' } }, fn)
const withholds: Scope = (fn) => provides(() => withoutContext(fn))
/** Each way the outer scope carries a context of its own: one it provides, and one it withholds. */
const OUTER_SCOPES = { provides, withholds }

test("a scope that withholds its context keeps the outer adapter's keys and none of that context", () => {
  const withheld = withholds(getRawContext)
  expect(withheld?.[SESSION]).toBe('session')
  expect(withheld?.[PROVIDED_CONTEXT]).toBeUndefined()
  expect(withheld?.[WITHHELD_CONTEXT]).toBe(true)
})

for (const [outer, inOuterScope] of Object.entries(OUTER_SCOPES)) {
  test(`a context provided inside a scope that ${outer} a context keeps the outer adapter's keys and reads its own`, () => {
    const nested = inOuterScope(() => provideTelefuncContext({ user: 'bob' }, getRawContext))
    expect(nested?.[SESSION]).toBe('session')
    expect(nested?.[PROVIDED_CONTEXT]).toEqual({ user: 'bob' })
    expect(nested?.[WITHHELD_CONTEXT]).toBeUndefined()
  })
}
