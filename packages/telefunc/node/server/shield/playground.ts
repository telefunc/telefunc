// Run this with `tsm` (https://www.npmjs.com/package/tsm)

import { __applyShield, shieldApply, shieldToHumandReadable, shieldType } from '../shield.js'

const t = shieldType

{
  __applyShield(telefunction, [t.string])
  function telefunction(...[]: any) {}
  console.log(shieldApply(telefunction, ['a']))
}

{
  __applyShield(telefunction, [t.string, t.optional(t.number)])
  function telefunction(...[]: any) {}
  console.log(shieldApply(telefunction, ['a', undefined, undefined]))
}

{
  __applyShield(telefunction, [{ a: { b: { c: t.const(42) } } }])
  function telefunction(...[]: any) {}
  console.log(shieldApply(telefunction, [{ a: { b: { c: 42 } } }]))
}

{
  const myTelefunctionShield = t.tuple(
    { a: t.number },
    t.or(t.string, t.number, t.const(null), {
      b: t.number,
      arr: t.tuple(t.number, t.const(undefined), t.or(t.const(1), t.const(true))),
    }),
    t.optional(t.array(t.number)),
  )
  console.log(shieldToHumandReadable(myTelefunctionShield))
}
