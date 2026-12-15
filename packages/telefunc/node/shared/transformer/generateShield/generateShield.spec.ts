import { logResult, testGenerateShield, testGenerateShieldsForFiles } from './generateShield.js'
import { Project } from 'ts-morph'
import { expect, describe, it, vi } from 'vitest'

// Hook ts-morph's Program.compilerObject getter once for the whole
// file. When `seenPrograms` is non-null, every getter access records
// the underlying ts.Program reference; this lets us count distinct
// Program rebuilds during a measured operation. When null, the hook
// is a transparent passthrough so other tests are unaffected.
let seenPrograms: Set<unknown> | null = null
{
  const tmp = new Project({ compilerOptions: { strict: true, skipLibCheck: true } })
  const proto = Object.getPrototypeOf(tmp.getProgram())
  const desc = Object.getOwnPropertyDescriptor(proto, 'compilerObject')
  if (!desc?.get) throw new Error('expected ts-morph Program.compilerObject getter')
  const origGet = desc.get
  Object.defineProperty(proto, 'compilerObject', {
    ...desc,
    get(this: unknown) {
      const value = origGet.call(this)
      seenPrograms?.add(value)
      return value
    },
  })
}

describe('generateShield', () => {
  it('generateShield, one telefunction', async () => {
    const src = `export function doSomething(arg: string) {

}`
    const shieldedSrc = await testGenerateShield(src)
    expect(shieldedSrc).toMatchInlineSnapshot(`
      "import { __applyShield, shield as __telefunc_shield, __applyReturnShields, __applyArgumentShields } from "telefunc";
      const __telefunc_t = __telefunc_shield.type;
      __applyShield(doSomething, [__telefunc_t.string]);
      "
    `)
  })

  it('generateShield, two telefunctions', async () => {
    const src = `export function doSomething(arg: string) {

}

export function doSomethingElse(arg: string | number, arg2: { val?: number }) {

}`
    const shieldedSrc = await testGenerateShield(src)
    expect(shieldedSrc).toMatchInlineSnapshot(`
      "import { __applyShield, shield as __telefunc_shield, __applyReturnShields, __applyArgumentShields } from "telefunc";
      const __telefunc_t = __telefunc_shield.type;
      __applyShield(doSomething, [__telefunc_t.string]);
      __applyShield(doSomethingElse, [__telefunc_t.or(__telefunc_t.number, __telefunc_t.string), { val: __telefunc_t.optional(__telefunc_t.number) }]);
      "
    `)
  })

  it('generateShield, real use case', async () => {
    const src = `import { __decorateTelefunction } from "telefunc";export function onFoo(bar: string, baz: Attending) {
        console.log({ bar });
}

export enum Attending {
        MAYBE = 'MAYBE',
        ATTENDING = 'ATTENDING',
        NOT_ATTENDING = 'NOT_ATTENDING',
        UNKNOWN = 'UNKNOWN'
}`
    const shieldedSrc = await testGenerateShield(src)
    expect(shieldedSrc).toMatchInlineSnapshot(`
      "import { __applyShield, shield as __telefunc_shield, __applyReturnShields, __applyArgumentShields } from "telefunc";
      const __telefunc_t = __telefunc_shield.type;
      __applyShield(onFoo, [__telefunc_t.string, __telefunc_t.or(__telefunc_t.const('UNKNOWN'), __telefunc_t.const('NOT_ATTENDING'), __telefunc_t.const('ATTENDING'), __telefunc_t.const('MAYBE'))]);
      "
    `)
  })

  it('generateShieldsForFiles, multi-file batch with non-colliding fileTags', async () => {
    const shields = await testGenerateShieldsForFiles([
      {
        fileName: 'foo.telefunc.ts',
        code: `export function foo(arg: string) {}`,
      },
      {
        fileName: 'bar.telefunc.ts',
        code: `export function bar(arg: number, opts: { x?: boolean }) {}`,
      },
      {
        fileName: 'baz.telefunc.ts',
        // Same export name as `foo` — verifies fileTag prevents alias collisions.
        code: `export function foo(arg: { val: string | number }) {}`,
      },
    ])
    expect(shields.get('foo.telefunc.ts')).toMatchInlineSnapshot(`
      "import { __applyShield, shield as __telefunc_shield, __applyReturnShields, __applyArgumentShields } from "telefunc";
      const __telefunc_t = __telefunc_shield.type;
      __applyShield(foo, [__telefunc_t.string]);
      "
    `)
    expect(shields.get('bar.telefunc.ts')).toMatchInlineSnapshot(`
      "import { __applyShield, shield as __telefunc_shield, __applyReturnShields, __applyArgumentShields } from "telefunc";
      const __telefunc_t = __telefunc_shield.type;
      __applyShield(bar, [__telefunc_t.number, { x: __telefunc_t.optional(__telefunc_t.boolean) }]);
      "
    `)
    expect(shields.get('baz.telefunc.ts')).toMatchInlineSnapshot(`
      "import { __applyShield, shield as __telefunc_shield, __applyReturnShields, __applyArgumentShields } from "telefunc";
      const __telefunc_t = __telefunc_shield.type;
      __applyShield(foo, [{ val: __telefunc_t.or(__telefunc_t.number, __telefunc_t.string) }]);
      "
    `)
  })

  it('generateShieldsForFiles, Program rebuilds do not scale with file count', async () => {
    const measure = async (n: number, prefix: string) => {
      seenPrograms = new Set()
      await testGenerateShieldsForFiles(
        Array.from({ length: n }, (_, i) => ({
          fileName: `${prefix}-${i}.telefunc.ts`,
          code: `export function fn${i}(arg: string, opt: { x?: number }) {}`,
        })),
      )
      const count = seenPrograms!.size
      seenPrograms = null
      return count
    }
    const small = await measure(2, 'small')
    const large = await measure(8, 'large')
    // Working impl: one TypeChecker handles every file in the read
    // loop, so distinct Program count is constant (1) regardless of N.
    // A regression to per-file generation would mutate the AST during
    // reads, invalidating the Program once per file — count would
    // scale with N (verified by injecting an addTypeAlias mid-loop:
    // small=3, large=9 with N=2 / N=8). `large <= small` cleanly
    // distinguishes both regimes.
    expect(large).toBeLessThanOrEqual(small)
  })

  it('edge cases', async () => {
    const code = `export { someFunc as onLoad }

const someFunc = async ({ name }: { name: string }) => {
  const message = 'Welcome ' + name
  return { message }
}`
    const codeShield = await testGenerateShield(code)
    expect(codeShield).toMatchInlineSnapshot(`
      "import { __applyShield, shield as __telefunc_shield, __applyReturnShields, __applyArgumentShields } from "telefunc";
      const __telefunc_t = __telefunc_shield.type;
      __applyShield(someFunc, [{ name: __telefunc_t.string }]);
      "
    `)
  })

  it('callable arg whose return is void/Promise<void> asserts `undefined` at runtime', async () => {
    // A callback typed `() => Promise<void>` must actually return `undefined` at runtime —
    // otherwise `if (await cb()) …` branches unpredictably on client-returned garbage. The
    // sub-shield therefore emits `[const(undefined)]` for void returns, not nothing.
    const code = `
export function onWithVoidCallback(cb: (percent: number) => Promise<void>) {}
export function onWithTypedCallback(cb: (n: number) => Promise<number>) {}
`
    const codeShield = await testGenerateShield(code)
    expect(codeShield).toMatchInlineSnapshot(`
      "import { __applyShield, shield as __telefunc_shield, __applyReturnShields, __applyArgumentShields } from "telefunc";
      const __telefunc_t = __telefunc_shield.type;
      __applyShield(onWithVoidCallback, [__telefunc_t.function]);
      __applyArgumentShields(onWithVoidCallback, { "0": { return: [__telefunc_t.const(undefined)] } });
      __applyShield(onWithTypedCallback, [__telefunc_t.function]);
      __applyArgumentShields(onWithTypedCallback, { "0": { return: [__telefunc_t.number] } });
      "
    `)
  })

  it('shielded-marker entries: every type (void, never, unknown) yields a concrete runtime shield', async () => {
    const code = `
import type { TELEFUNC_SHIELDS } from './shieldKey.js'
declare global {
  namespace Telefunc {
    interface ShieldTypeMap {}
  }
}
type Payload<T, U> = {
  readonly [TELEFUNC_SHIELDS]: {
    data: T
    ack: U
    empty: never
  }
}
export function onMixed(arg: Payload<string, void>) {}
`
    // data = string → __telefunc_t.string
    // ack  = void   → __telefunc_t.const(undefined)  (accepts only undefined)
    // empty = never → __telefunc_t.never             (rejects every value)
    // No entry is silently skipped — every TS type position gets a concrete runtime validator.
    const codeShield = await testGenerateShield(code)
    expect(codeShield).toMatchInlineSnapshot(`
      "import { __applyShield, shield as __telefunc_shield, __applyReturnShields, __applyArgumentShields } from "telefunc";
      const __telefunc_t = __telefunc_shield.type;
      __applyShield(onMixed, [{  }]);
      __applyArgumentShields(onMixed, { "0": { data: [__telefunc_t.string], ack: [__telefunc_t.const(undefined)], empty: [__telefunc_t.never] } });
      "
    `)
  })

  it('ExtensionType picks most-specific when multiple ShieldTypeMap entries match', async () => {
    const code = `
declare global {
  namespace Telefunc {
    interface ShieldTypeMap {
      animal: { __brand_animal: true }
      dog: { __brand_animal: true; __brand_dog: true }
    }
  }
}
export function onAnimalArg(a: { __brand_animal: true }) {}
export function onDogArg(d: { __brand_animal: true; __brand_dog: true }) {}
`
    const codeShield = await testGenerateShield(code)
    expect(codeShield).toMatchInlineSnapshot(`
      "import { __applyShield, shield as __telefunc_shield, __applyReturnShields, __applyArgumentShields } from "telefunc";
      const __telefunc_t = __telefunc_shield.type;
      __applyShield(onAnimalArg, [__telefunc_t.animal]);
      __applyShield(onDogArg, [__telefunc_t.dog]);
      "
    `)
  })
})

// ===========================================================================
// Characterization tests — black-box snapshots of `testGenerateShield()`.
//
// These pin the *exact* generated code for every code path of the shield
// generator (every `walkSites` branch × arg/return side, every leaf type,
// grouping/path-key shapes, and the failure path). They intentionally test
// only observable output (source in → shield code out), so they survive an
// internal refactor and flag any behavioral drift precisely. Where current
// behavior is subtle or surprising, a comment calls it out.
// ===========================================================================

describe('main shield — scalar & leaf types', () => {
  it('primitives & built-in special types (boolean, Date, File, Blob, ReadableStream, any, unknown)', async () => {
    const code = `export function onLeaf(
  a: boolean, b: Date, c: File, d: Blob, e: ReadableStream, f: any, g: unknown,
) {}`
    expect(await testGenerateShield(code)).toMatchInlineSnapshot(`
      "import { __applyShield, shield as __telefunc_shield, __applyReturnShields, __applyArgumentShields } from "telefunc";
      const __telefunc_t = __telefunc_shield.type;
      __applyShield(onLeaf, [__telefunc_t.boolean, __telefunc_t.date, __telefunc_t.file, __telefunc_t.blob, __telefunc_t.readableStream, __telefunc_t.any, __telefunc_t.any]);
      "
    `)
  })

  it('union → or()', async () => {
    const code = `export function onUnion(a: string | number) {}`
    expect(await testGenerateShield(code)).toMatchInlineSnapshot(`
      "import { __applyShield, shield as __telefunc_shield, __applyReturnShields, __applyArgumentShields } from "telefunc";
      const __telefunc_t = __telefunc_shield.type;
      __applyShield(onUnion, [__telefunc_t.or(__telefunc_t.number, __telefunc_t.string)]);
      "
    `)
  })

  it('nullable → nullable()', async () => {
    const code = `export function onNullable(a: string | null) {}`
    expect(await testGenerateShield(code)).toMatchInlineSnapshot(`
      "import { __applyShield, shield as __telefunc_shield, __applyReturnShields, __applyArgumentShields } from "telefunc";
      const __telefunc_t = __telefunc_shield.type;
      __applyShield(onNullable, [__telefunc_t.nullable(__telefunc_t.string)]);
      "
    `)
  })

  it('optional parameter → optional()', async () => {
    const code = `export function onOptional(a?: number) {}`
    expect(await testGenerateShield(code)).toMatchInlineSnapshot(`
      "import { __applyShield, shield as __telefunc_shield, __applyReturnShields, __applyArgumentShields } from "telefunc";
      const __telefunc_t = __telefunc_shield.type;
      __applyShield(onOptional, [__telefunc_t.optional(__telefunc_t.number)]);
      "
    `)
  })

  it('literal types → const()', async () => {
    const code = `export function onLiteral(a: 'x' | 'y', b: 42, c: true) {}`
    expect(await testGenerateShield(code)).toMatchInlineSnapshot(`
      "import { __applyShield, shield as __telefunc_shield, __applyReturnShields, __applyArgumentShields } from "telefunc";
      const __telefunc_t = __telefunc_shield.type;
      __applyShield(onLiteral, [__telefunc_t.or(__telefunc_t.const('y'), __telefunc_t.const('x')), __telefunc_t.const(42), __telefunc_t.const(true)]);
      "
    `)
  })

  it('void top-level arg → optional(const(undefined))', async () => {
    const code = `export function onVoidArg(a: void) {}`
    expect(await testGenerateShield(code)).toMatchInlineSnapshot(`
      "import { __applyShield, shield as __telefunc_shield, __applyReturnShields, __applyArgumentShields } from "telefunc";
      const __telefunc_t = __telefunc_shield.type;
      __applyShield(onVoidArg, [__telefunc_t.optional(__telefunc_t.const(undefined))]);
      "
    `)
  })

  it('array arg → array() and is terminal (no sub-shield walked into the element callable)', async () => {
    const code = `export function onArray(cbs: Array<() => void>) {}`
    expect(await testGenerateShield(code)).toMatchInlineSnapshot(`
      "import { __applyShield, shield as __telefunc_shield, __applyReturnShields, __applyArgumentShields } from "telefunc";
      const __telefunc_t = __telefunc_shield.type;
      __applyShield(onArray, [__telefunc_t.array(__telefunc_t.function)]);
      "
    `)
  })

  it('class instance arg is expanded structurally for the main shield (and not recursed for sub-shields)', async () => {
    const code = `class Foo { x = 1 }
export function onClassArg(foo: Foo) {}`
    expect(await testGenerateShield(code)).toMatchInlineSnapshot(`
      "import { __applyShield, shield as __telefunc_shield, __applyReturnShields, __applyArgumentShields } from "telefunc";
      const __telefunc_t = __telefunc_shield.type;
      __applyShield(onClassArg, [{ x: __telefunc_t.number }]);
      "
    `)
  })
})

describe('main shield — failure cases (no shield line emitted)', () => {
  // When the type doesn't resolve to a string literal, `mainShield === undefined`:
  // the record is marked `failed` and NO `__applyShield(...)` line is emitted.
  // (The failure is otherwise surfaced via logResult() warnings, which the test
  // harness doesn't invoke — so here we observe it as the absence of a shield line.)
  it('`never` top-level arg fails (only the header is emitted)', async () => {
    const code = `export function onNeverArg(a: never) {}`
    expect(await testGenerateShield(code)).toMatchInlineSnapshot(`
      "import { __applyShield, shield as __telefunc_shield, __applyReturnShields, __applyArgumentShields } from "telefunc";
      const __telefunc_t = __telefunc_shield.type;
      "
    `)
  })

  it('`undefined` top-level arg fails (only the header is emitted)', async () => {
    const code = `export function onUndefinedArg(a: undefined) {}`
    expect(await testGenerateShield(code)).toMatchInlineSnapshot(`
      "import { __applyShield, shield as __telefunc_shield, __applyReturnShields, __applyArgumentShields } from "telefunc";
      const __telefunc_t = __telefunc_shield.type;
      "
    `)
  })
})

describe('argument sub-shields — callbacks flowing into a telefunction', () => {
  it('callback returning a typed value (sync and Promise resolve identically via Awaited)', async () => {
    const code = `export function onSyncCb(cb: () => number) {}
export function onAsyncCb(cb: () => Promise<number>) {}`
    expect(await testGenerateShield(code)).toMatchInlineSnapshot(`
      "import { __applyShield, shield as __telefunc_shield, __applyReturnShields, __applyArgumentShields } from "telefunc";
      const __telefunc_t = __telefunc_shield.type;
      __applyShield(onSyncCb, [__telefunc_t.function]);
      __applyArgumentShields(onSyncCb, { "0": { return: [__telefunc_t.number] } });
      __applyShield(onAsyncCb, [__telefunc_t.function]);
      __applyArgumentShields(onAsyncCb, { "0": { return: [__telefunc_t.number] } });
      "
    `)
  })

  it('callback parameters are ignored on the arg side — only its return type is shielded', async () => {
    const code = `export function onCbParams(cb: (a: string, b: number) => Promise<boolean>) {}`
    expect(await testGenerateShield(code)).toMatchInlineSnapshot(`
      "import { __applyShield, shield as __telefunc_shield, __applyReturnShields, __applyArgumentShields } from "telefunc";
      const __telefunc_t = __telefunc_shield.type;
      __applyShield(onCbParams, [__telefunc_t.function]);
      __applyArgumentShields(onCbParams, { "0": { return: [__telefunc_t.boolean] } });
      "
    `)
  })

  it('callback returning an object containing another callable — return shielded flat, no deep recurse', async () => {
    const code = `export function onCbNestedReturn(cb: () => Promise<{ inner: () => void }>) {}`
    expect(await testGenerateShield(code)).toMatchInlineSnapshot(`
      "import { __applyShield, shield as __telefunc_shield, __applyReturnShields, __applyArgumentShields } from "telefunc";
      const __telefunc_t = __telefunc_shield.type;
      __applyShield(onCbNestedReturn, [__telefunc_t.function]);
      __applyArgumentShields(onCbNestedReturn, { "0": { return: [{ inner: __telefunc_t.function }] } });
      "
    `)
  })

  it('multiple callback args → distinct path keys "0" and "1"', async () => {
    const code = `export function onMultiCb(first: (a: number) => void, second: (b: string) => Promise<number>) {}`
    expect(await testGenerateShield(code)).toMatchInlineSnapshot(`
      "import { __applyShield, shield as __telefunc_shield, __applyReturnShields, __applyArgumentShields } from "telefunc";
      const __telefunc_t = __telefunc_shield.type;
      __applyShield(onMultiCb, [__telefunc_t.function, __telefunc_t.function]);
      __applyArgumentShields(onMultiCb, { "0": { return: [__telefunc_t.const(undefined)] }, "1": { return: [__telefunc_t.number] } });
      "
    `)
  })

  it('callback nested in an ANONYMOUS object arg → compound path key "0.onProgress"', async () => {
    const code = `export function onAnonOpts(opts: { onProgress: (n: number) => Promise<void> }) {}`
    expect(await testGenerateShield(code)).toMatchInlineSnapshot(`
      "import { __applyShield, shield as __telefunc_shield, __applyReturnShields, __applyArgumentShields } from "telefunc";
      const __telefunc_t = __telefunc_shield.type;
      __applyShield(onAnonOpts, [{ onProgress: __telefunc_t.function }]);
      __applyArgumentShields(onAnonOpts, { "0.onProgress": { return: [__telefunc_t.const(undefined)] } });
      "
    `)
  })

  it('callback nested in a TUPLE arg → compound path key "0.0"', async () => {
    const code = `export function onTupleArg(pair: [(n: number) => void, string]) {}`
    expect(await testGenerateShield(code)).toMatchInlineSnapshot(`
      "import { __applyShield, shield as __telefunc_shield, __applyReturnShields, __applyArgumentShields } from "telefunc";
      const __telefunc_t = __telefunc_shield.type;
      __applyShield(onTupleArg, [__telefunc_t.tuple(__telefunc_t.function, __telefunc_t.string)]);
      __applyArgumentShields(onTupleArg, { "0.0": { return: [__telefunc_t.const(undefined)] } });
      "
    `)
  })

  it('callback inside a NAMED interface is NOT recursed → no sub-shield (only anonymous and mapped objects descend)', async () => {
    const code = `interface NamedOpts { onProgress: (n: number) => void }
export function onNamedOpts(opts: NamedOpts) {}`
    expect(await testGenerateShield(code)).toMatchInlineSnapshot(`
      "import { __applyShield, shield as __telefunc_shield, __applyReturnShields, __applyArgumentShields } from "telefunc";
      const __telefunc_t = __telefunc_shield.type;
      __applyShield(onNamedOpts, [{ onProgress: __telefunc_t.function }]);
      "
    `)
  })
})

describe('return sub-shields — values flowing out of a telefunction', () => {
  it('telefunction returning a callable directly → key "" with the callback parameter shields as `args`', async () => {
    const code = `export function onReturnsCb(): (a: string, b: number) => Promise<boolean> { return async () => true }`
    expect(await testGenerateShield(code)).toMatchInlineSnapshot(`
      "import { __applyShield, shield as __telefunc_shield, __applyReturnShields, __applyArgumentShields } from "telefunc";
      const __telefunc_t = __telefunc_shield.type;
      __applyShield(onReturnsCb, []);
      __applyReturnShields(onReturnsCb, { "": { args: [__telefunc_t.string, __telefunc_t.number] } });
      "
    `)
  })

  it('return object containing a callable → key "cb"', async () => {
    const code = `export function onReturnsObj(): { cb: () => Promise<number> } { return { cb: async () => 1 } }`
    expect(await testGenerateShield(code)).toMatchInlineSnapshot(`
      "import { __applyShield, shield as __telefunc_shield, __applyReturnShields, __applyArgumentShields } from "telefunc";
      const __telefunc_t = __telefunc_shield.type;
      __applyShield(onReturnsObj, []);
      __applyReturnShields(onReturnsObj, { "cb": { args: [] } });
      "
    `)
  })

  it('return tuple containing a callable → key "0"', async () => {
    const code = `export function onReturnsTuple(): [() => Promise<string>, number] { return [async () => 'x', 1] }`
    expect(await testGenerateShield(code)).toMatchInlineSnapshot(`
      "import { __applyShield, shield as __telefunc_shield, __applyReturnShields, __applyArgumentShields } from "telefunc";
      const __telefunc_t = __telefunc_shield.type;
      __applyShield(onReturnsTuple, []);
      __applyReturnShields(onReturnsTuple, { "0": { args: [] } });
      "
    `)
  })

  it('async telefunction return is unwrapped via Awaited before walking', async () => {
    const code = `export async function onAsyncReturn(): Promise<{ cb: () => Promise<string> }> { return { cb: async () => 'x' } }`
    expect(await testGenerateShield(code)).toMatchInlineSnapshot(`
      "import { __applyShield, shield as __telefunc_shield, __applyReturnShields, __applyArgumentShields } from "telefunc";
      const __telefunc_t = __telefunc_shield.type;
      __applyShield(onAsyncReturn, []);
      __applyReturnShields(onAsyncReturn, { "cb": { args: [] } });
      "
    `)
  })

  it('void return emits no return sub-shield', async () => {
    const code = `export function onVoidReturn(): void {}`
    expect(await testGenerateShield(code)).toMatchInlineSnapshot(`
      "import { __applyShield, shield as __telefunc_shield, __applyReturnShields, __applyArgumentShields } from "telefunc";
      const __telefunc_t = __telefunc_shield.type;
      __applyShield(onVoidReturn, []);
      "
    `)
  })

  it('self-referencing return type terminates; callables beside it and in siblings sharing a type are shielded', async () => {
    const code = `type Link = { [K in 'next']: Link }
export function onLink(): Link { throw new Error('unavailable') }
type Node = { [K in 'next' | 'onEvent']: K extends 'next' ? Node : (x: string) => void }
export function onNode(): Node { throw new Error('unavailable') }
type Opts = { cb: () => Promise<number> }
export function onShared(): { a: Opts; b: Opts } { throw new Error('unavailable') }`
    expect(await testGenerateShield(code)).toMatchInlineSnapshot(`
      "import { __applyShield, shield as __telefunc_shield, __applyReturnShields, __applyArgumentShields } from "telefunc";
      const __telefunc_t = __telefunc_shield.type;
      __applyShield(onLink, []);
      __applyShield(onNode, []);
      __applyReturnShields(onNode, { "onEvent": { args: [__telefunc_t.string] } });
      __applyShield(onShared, []);
      __applyReturnShields(onShared, { "a.cb": { args: [] }, "b.cb": { args: [] } });
      "
    `)
  })

  it('emits object keys that are not identifiers as valid JavaScript', async () => {
    const code = String.raw`export function onKeys(value: { 'full-name': string; 'a"b\\c': number; 'line\nbreak': boolean; __proto__: string; plain: string }) {}
export async function onMapped(): Promise<Record<'cb', (value: { 'full-name': string }) => Promise<number>>> { throw new Error('unavailable') }`
    const generated = await testGenerateShield(code)
    const calls: Record<string, unknown[]> = {}
    const record = (name: string) => (fn: string, shields: unknown) => void (calls[`${name}(${fn})`] = [shields])
    new Function(
      '__applyShield',
      '__applyReturnShields',
      '__applyArgumentShields',
      '__telefunc_shield',
      'onKeys',
      'onMapped',
      generated.replace(/^import .*$/m, ''),
    )(
      record('__applyShield'),
      record('__applyReturnShields'),
      record('__applyArgumentShields'),
      { type: new Proxy({}, { get: (_, type) => type }) },
      'onKeys',
      'onMapped',
    )
    const [[onKeysArg]] = calls['__applyShield(onKeys)'] as [[object]]
    expect(Object.getOwnPropertyNames(onKeysArg).sort()).toEqual(
      ['full-name', 'a"b\\c', 'line\nbreak', '__proto__', 'plain'].sort(),
    )
    expect(Object.getPrototypeOf(onKeysArg)).toBe(Object.prototype)
    expect(calls['__applyReturnShields(onMapped)']).toEqual([{ cb: { args: [{ 'full-name': 'string' }] } }])
  })
})

describe('TELEFUNC_SHIELDS marker', () => {
  it('marker on the RETURN position with a generic parameter', async () => {
    const code = `import type { TELEFUNC_SHIELDS } from './shieldKey.js'
type Box<T> = { readonly [TELEFUNC_SHIELDS]: { value: T } }
export function onBoxReturn(): Box<number> { return {} as any }`
    expect(await testGenerateShield(code)).toMatchInlineSnapshot(`
      "import { __applyShield, shield as __telefunc_shield, __applyReturnShields, __applyArgumentShields } from "telefunc";
      const __telefunc_t = __telefunc_shield.type;
      __applyShield(onBoxReturn, []);
      __applyReturnShields(onBoxReturn, { "": { value: [__telefunc_t.number] } });
      "
    `)
  })

  it('marker with multiple entries → grouped under one path key', async () => {
    const code = `import type { TELEFUNC_SHIELDS } from './shieldKey.js'
type Multi = { readonly [TELEFUNC_SHIELDS]: { a: string; b: number; c: boolean } }
export function onMultiMarker(arg: Multi) {}`
    expect(await testGenerateShield(code)).toMatchInlineSnapshot(`
      "import { __applyShield, shield as __telefunc_shield, __applyReturnShields, __applyArgumentShields } from "telefunc";
      const __telefunc_t = __telefunc_shield.type;
      __applyShield(onMultiMarker, [{  }]);
      __applyArgumentShields(onMultiMarker, { "0": { a: [__telefunc_t.string], b: [__telefunc_t.number], c: [__telefunc_t.boolean] } });
      "
    `)
  })
})

describe('ShieldTypeMap extensions', () => {
  // NOTE: `getProject()` caches one ts-morph Project per tsconfig (here the no-tsconfig
  // one) for the whole spec run, and virtual telefunc files are never removed from it —
  // so every `declare global { … ShieldTypeMap … }` accumulates across tests. Each test
  // below therefore uses a UNIQUE brand so its arg matches only its own key, keeping the
  // snapshots order-independent. Reuse a brand across tests and they'll cross-contaminate.
  it('basic single match → __telefunc_t.<key>', async () => {
    const code = `declare global {
  namespace Telefunc {
    interface ShieldTypeMap {
      widget: { __brand_widget: true }
    }
  }
}
export function onWidget(a: { __brand_widget: true }) {}`
    expect(await testGenerateShield(code)).toMatchInlineSnapshot(`
      "import { __applyShield, shield as __telefunc_shield, __applyReturnShields, __applyArgumentShields } from "telefunc";
      const __telefunc_t = __telefunc_shield.type;
      __applyShield(onWidget, [__telefunc_t.widget]);
      "
    `)
  })

  it('extension type resolves inside a callback-return sub-shield position', async () => {
    const code = `declare global {
  namespace Telefunc {
    interface ShieldTypeMap {
      gizmo: { __brand_gizmo: true }
    }
  }
}
export function onGizmoCb(cb: () => Promise<{ __brand_gizmo: true }>) {}`
    expect(await testGenerateShield(code)).toMatchInlineSnapshot(`
      "import { __applyShield, shield as __telefunc_shield, __applyReturnShields, __applyArgumentShields } from "telefunc";
      const __telefunc_t = __telefunc_shield.type;
      __applyShield(onGizmoCb, [__telefunc_t.function]);
      __applyArgumentShields(onGizmoCb, { "0": { return: [__telefunc_t.gizmo] } });
      "
    `)
  })
})

describe('combinations & module-level output', () => {
  it('both argument and return sub-shields on the same telefunction', async () => {
    const code = `export function onBoth(cb: (n: number) => void): () => Promise<string> { return async () => 'x' }`
    expect(await testGenerateShield(code)).toMatchInlineSnapshot(`
      "import { __applyShield, shield as __telefunc_shield, __applyReturnShields, __applyArgumentShields } from "telefunc";
      const __telefunc_t = __telefunc_shield.type;
      __applyShield(onBoth, [__telefunc_t.function]);
      __applyReturnShields(onBoth, { "": { args: [] } });
      __applyArgumentShields(onBoth, { "0": { return: [__telefunc_t.const(undefined)] } });
      "
    `)
  })

  it('mix of shielded fn, plain fn, and a non-function export (the const is skipped)', async () => {
    const code = `export const notAFn = 123
export function onPlain(a: string) {}
export function onWithCb(cb: () => void) {}`
    expect(await testGenerateShield(code)).toMatchInlineSnapshot(`
      "import { __applyShield, shield as __telefunc_shield, __applyReturnShields, __applyArgumentShields } from "telefunc";
      const __telefunc_t = __telefunc_shield.type;
      __applyShield(onPlain, [__telefunc_t.string]);
      __applyShield(onWithCb, [__telefunc_t.function]);
      __applyArgumentShields(onWithCb, { "0": { return: [__telefunc_t.const(undefined)] } });
      "
    `)
  })

  it('default export is shielded', async () => {
    const code = `export default function onDefault(arg: string) {}`
    expect(await testGenerateShield(code)).toMatchInlineSnapshot(`
      "import { __applyShield, shield as __telefunc_shield, __applyReturnShields, __applyArgumentShields } from "telefunc";
      const __telefunc_t = __telefunc_shield.type;
      __applyShield(onDefault, [__telefunc_t.string]);
      "
    `)
  })

  it('module with no function exports → only the header is emitted', async () => {
    const code = `export const x = 1
export type Y = string`
    expect(await testGenerateShield(code)).toMatchInlineSnapshot(`
      "import { __applyShield, shield as __telefunc_shield, __applyReturnShields, __applyArgumentShields } from "telefunc";
      const __telefunc_t = __telefunc_shield.type;
      "
    `)
  })

  it('empty module → only the header is emitted', async () => {
    const code = `const x = 1`
    expect(await testGenerateShield(code)).toMatchInlineSnapshot(`
      "import { __applyShield, shield as __telefunc_shield, __applyReturnShields, __applyArgumentShields } from "telefunc";
      const __telefunc_t = __telefunc_shield.type;
      "
    `)
  })
})

// Runs last: `logResult()` may only log once per process.
describe('result recording', () => {
  it('generateShieldsForFiles returns results without recording them', async () => {
    await testGenerateShieldsForFiles([{ fileName: 'unserved.telefunc.ts', code: `export function unserved() {}` }])
    const log = vi.spyOn(console, 'log').mockImplementation(() => {})
    logResult('/', '', null)
    expect(log).not.toHaveBeenCalled()
    log.mockRestore()
  })
})
