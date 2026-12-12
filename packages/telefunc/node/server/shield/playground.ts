// Run this with `tsm` (https://www.npmjs.com/package/tsm)

import { shield, shieldWrappers, shieldToHumandReadable } from '../shield.js'

const t = shield.type

{
  const telefunction = shield(t.string, async (_a) => {})
  console.log(shieldWrappers.get(telefunction)!.parse(['a']))
}

{
  const telefunction = shield(t.string, t.optional(t.number), async (_a, _b) => {})
  console.log(shieldWrappers.get(telefunction)!.parse(['a', 42]))
}

{
  const telefunction = shield({ a: { b: { c: t.const(42) } } }, async (_a) => {})
  console.log(shieldWrappers.get(telefunction)!.parse([{ a: { b: { c: 42 } } }]))
}

{
  const myTelefunctionShield = [
    { a: t.number },
    t.or(t.string, t.number, t.const(null), {
      b: t.number,
      arr: t.tuple(t.number, t.const(undefined), t.or(t.const(1), t.const(true))),
    }),
    t.optional(t.array(t.number)),
  ]
  console.log(shieldToHumandReadable(myTelefunctionShield))
}
