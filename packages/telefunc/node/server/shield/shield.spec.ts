import { shield, shieldApply, shieldToHumandReadable, __applyShield, shieldType } from '../shield.js'
import { string } from './schemas.fixture.js'
import { expect, describe, it } from 'vitest'

describe('shield', () => {
  it('shield - basic', () => {
    __applyShield(onNewTodoItem, [shieldType.string])
    function onNewTodoItem(_text: string) {}
    expect(shieldApply(onNewTodoItem, ['a'])).toBe(true)
    expect(shieldApply(onNewTodoItem, [1])).toBe('[root] > [tuple: element 0] is `number` but should be `string`.')
    expect(shieldApply(onNewTodoItem, [])).toBe('[root] > [tuple: element 0] is `undefined` but should be `string`.')
  })

  it("__applyShield() installs no generated shield on a telefunction that has the user's shield()", () => {
    const telefunction = shield(string, async () => {})
    __applyShield(telefunction, [shieldType.number])
    expect(telefunction).not.toHaveProperty('__telefunc_shield')
  })

  it('shield - human readable', () => {
    const t = shieldType
    expect(shieldToHumandReadable([t.string, t.number])).toBe('[string,number]')
    expect(shieldToHumandReadable([t.string, t.optional(t.number)])).toBe('[string,number|undefined]')
    expect(shieldToHumandReadable([{ a: t.string, b: t.nullable(t.number) }])).toBe('[{a:string,b:number|null}]')
    expect(shieldToHumandReadable(myTelefunctionShield)).toBe(
      '[{a:number},string|number|null|{b:number,arr:[number,undefined,1|true]},number[]|undefined]',
    )
  })

  it('shield - unit', () => {
    const t = shieldType

    {
      const telefunction = (...[]: any) => {}
      __applyShield(telefunction, [t.string, t.optional(t.number)])
      expect(shieldApply(telefunction, ['a', 1])).toBe(true)
      expect(shieldApply(telefunction, ['a', undefined])).toBe(true)
      expect(shieldApply(telefunction, ['a', undefined, undefined])).toBe(true)
      expect(shieldApply(telefunction, ['a'])).toBe(true)
      expect(shieldApply(telefunction, ['a', false])).toBe('[root] > [tuple: element 1] is of wrong type')
    }

    {
      const telefunction = (...[]: any) => {}
      __applyShield(telefunction, [t.string, t.nullable(t.number)])
      expect(shieldApply(telefunction, ['a', 1])).toBe(true)
      expect(shieldApply(telefunction, ['a', null])).toBe(true)
      expect(shieldApply(telefunction, ['a', null, undefined])).toBe(true)
      expect(shieldApply(telefunction, ['a', undefined])).toBe('[root] > [tuple: element 1] is of wrong type')
      expect(shieldApply(telefunction, ['a'])).toBe('[root] > [tuple: element 1] is of wrong type')
    }

    {
      const telefunction = (...[]: any) => {}
      __applyShield(telefunction, [t.or(t.string, t.number)])
      expect(shieldApply(telefunction, ['a'])).toBe(true)
      expect(shieldApply(telefunction, [1])).toBe(true)
      expect(shieldApply(telefunction, [1, 1])).toBe('[root] > [tuple: element 1] is `1` but should be `undefined`.')
    }

    {
      const telefunction = (...[]: [{ a: [string, number] }]) => {}
      __applyShield(telefunction, [{ a: t.tuple(t.string, t.number) }])
      expect(shieldApply(telefunction, [{ a: ['', 0] }])).toBe(true)
      expect(shieldApply(telefunction, [{}])).toBe(
        '[root] > [tuple: element 0] > [object: value of key `a`] is `undefined` but should be `tuple`.',
      )
    }

    {
      const telefunction = (_a: unknown) => {}
      __applyShield(telefunction, [t.object(t.number)])
      expect(shieldApply(telefunction, [{ k: 'some string' }])).toBe(
        '[root] > [tuple: element 0] > [object: value of key `k`] is `string` but should be `number`.',
      )
    }
    {
      const telefunction = (_a: unknown) => {}
      __applyShield(telefunction, [{ a: { b: { c: t.const(42) } } }])
      expect(shieldApply(telefunction, [{ a: { b: { c: 'some string' } } }])).toBe(
        '[root] > [tuple: element 0] > [object: value of key `a`] > [object: value of key `b`] > [object: value of key `c`] is `some string` but should be `42`.',
      )
    }
    {
      const telefunction = (_a: unknown) => {}
      __applyShield(telefunction, [{ a: { b: { c: t.const(42) } } }])
      expect(shieldApply(telefunction, [{ a: { b: { d: 42 } } }])).toBe(
        '[root] > [tuple: element 0] > [object: value of key `a`] > [object: value of key `b`] > [object: value of key `c`] is `undefined` but should be `42`.',
      )
    }
    {
      const telefunction = (_a: unknown) => {}
      __applyShield(telefunction, [{ a: { b: { c: t.const(42) } } }])
      expect(shieldApply(telefunction, [{ a: { b: { c: 42, d: 42 } } }])).toBe(
        '[root] > [tuple: element 0] > [object: value of key `a`] > [object: value of key `b`] > [object: value of key `d`] is `42` but should be `undefined`.',
      )
    }
  })

  const t = shieldType
  const myTelefunctionShield = t.tuple(
    { a: t.number },
    t.or(t.string, t.number, t.const(null), {
      b: t.number,
      arr: t.tuple(t.number, t.const(undefined), t.or(t.const(1), t.const(true))),
    }),
    t.optional(t.array(t.number)),
  )
  it('shield - full', () => {
    __applyShield(myTelefunction, myTelefunctionShield)
    function myTelefunction(...[]: any) {}
    expect(shieldApply(myTelefunction, [{ a: 1 }, 'b', [22, 33]])).toBe(true)
    expect(shieldApply(myTelefunction, [{ a: 0 }, null, []])).toBe(true)
    expect(shieldApply(myTelefunction, [{ a: -Infinity }, { b: 42, arr: [1, undefined, true] }, [22, 33, 44]])).toBe(
      true,
    )
    expect(shieldApply(myTelefunction, [{ a: 0 }, ''])).toBe(true)
    expect(shieldApply(myTelefunction, [{ a: '' }])).toBe(
      '[root] > [tuple: element 0] > [object: value of key `a`] is `string` but should be `number`.',
    )
    expect(shieldApply(myTelefunction, [{ a: 0 }])).toBe('[root] > [tuple: element 1] is of wrong type')
    expect(shieldApply(myTelefunction, [])).toBe('[root] > [tuple: element 0] is `undefined` but should be `object`.')
  })
})
