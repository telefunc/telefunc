import { testGenerateShield } from './generateShield.js'
import * as telefunc from '../../../server/index.js'
import { shieldApply } from '../../../server/shield.js'
import { Project, ts } from 'ts-morph'
import { expect, describe, it } from 'vitest'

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
      const __telefunc_type0 = __telefunc_t.lazy(() => ({ "val": __telefunc_t.optional(__telefunc_t.number) }));
      __applyShield(doSomething, [__telefunc_t.string]);
      __applyShield(doSomethingElse, [__telefunc_t.or(__telefunc_t.string, __telefunc_t.number), __telefunc_type0]);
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
      const __telefunc_type0 = __telefunc_t.lazy(() => (__telefunc_t.or(__telefunc_t.const("MAYBE"), __telefunc_t.const("ATTENDING"), __telefunc_t.const("NOT_ATTENDING"), __telefunc_t.const("UNKNOWN"))));
      __applyShield(onFoo, [__telefunc_t.string, __telefunc_type0]);
      "
    `)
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
      const __telefunc_type0 = __telefunc_t.lazy(() => ({ "name": __telefunc_t.string }));
      __applyShield(someFunc, [__telefunc_type0]);
      "
    `)
  })

  it('callable arg whose return is Promise<void> asserts `undefined` at runtime', async () => {
    // A callback typed `() => Promise<void>` must actually return `undefined` at runtime —
    // otherwise `if (await cb()) …` branches unpredictably on client-returned garbage. The
    // sub-shield therefore emits `[const(undefined)]`, not nothing.
    const code = `
export function onWithVoidCallback(cb: (percent: number) => Promise<void>) {}
export function onWithTypedCallback(cb: (n: number) => Promise<number>) {}
`
    const codeShield = await testGenerateShield(code)
    expect(codeShield).toMatchInlineSnapshot(`
      "import { __applyShield, shield as __telefunc_shield, __applyReturnShields, __applyArgumentShields } from "telefunc";
      const __telefunc_t = __telefunc_shield.type;
      __applyShield(onWithVoidCallback, [__telefunc_t.function]);
      __applyShield(onWithTypedCallback, [__telefunc_t.function]);
      const __telefunc_passed0 = { fields: { "0": () => __telefunc_passed2 }, others: [] };
      const __telefunc_passed1 = { fields: { "0": () => __telefunc_passed3 }, others: [] };
      const __telefunc_passed2 = { shields: { return: [__telefunc_t.const(undefined)] } };
      const __telefunc_passed3 = { shields: { return: [__telefunc_t.number] } };
      __applyArgumentShields(onWithVoidCallback, __telefunc_passed0);
      __applyArgumentShields(onWithTypedCallback, __telefunc_passed1);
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
      const __telefunc_type0 = __telefunc_t.lazy(() => (__telefunc_t.nonNullish));
      __applyShield(onMixed, [__telefunc_type0]);
      const __telefunc_passed0 = { fields: { "0": () => __telefunc_passed1 }, others: [] };
      const __telefunc_passed1 = { shields: { data: [__telefunc_t.string], ack: [__telefunc_t.const(undefined)], empty: [__telefunc_t.never] } };
      __applyArgumentShields(onMixed, __telefunc_passed0);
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
// generator (every place of a function × arg/return side, every leaf type,
// and the shapes that hold it). They intentionally test
// only observable output (source in → shield code out), so they survive an
// internal refactor and flag any behavioral drift precisely. Where current
// behavior is subtle or surprising, a comment calls it out.
// ===========================================================================

describe('main shield — scalar & leaf types', () => {
  it('primitives & built-in special types', async () => {
    const code = `export function onLeaf(
  a: boolean, b: Date, c: File, d: Blob, e: ReadableStream, f: any, g: unknown,
  h: ReadableStream<Uint8Array<ArrayBuffer>>, i: Uint8Array, j: Uint8Array<ArrayBuffer>, k: bigint, l: 1n, m: RegExp,
) {}`
    expect(await testGenerateShield(code)).toMatchInlineSnapshot(`
      "import { __applyShield, shield as __telefunc_shield, __applyReturnShields, __applyArgumentShields } from "telefunc";
      const __telefunc_t = __telefunc_shield.type;
      __applyShield(onLeaf, [__telefunc_t.boolean, __telefunc_t.date, __telefunc_t.file, __telefunc_t.blob, __telefunc_t.readableStream, __telefunc_t.any, __telefunc_t.any, __telefunc_t.readableStream, __telefunc_t.uint8Array, __telefunc_t.uint8Array, __telefunc_t.bigint, __telefunc_t.const(1n), __telefunc_t.regExp]);
      "
    `)
  })

  it('Map → map(), Set → set(), and their read-only forms, as a read-only array → array()', async () => {
    const code = `export function onCollections(
  a: Map<string, { id: number }>, b: ReadonlyMap<'x', number | null>, c: Set<string>, d: ReadonlySet<bigint>,
  e: readonly string[], f: readonly [string, number], g: Map<string, number> | Set<string>,
) {}`
    expect(await testGenerateShield(code)).toMatchInlineSnapshot(`
      "import { __applyShield, shield as __telefunc_shield, __applyReturnShields, __applyArgumentShields } from "telefunc";
      const __telefunc_t = __telefunc_shield.type;
      const __telefunc_type0 = __telefunc_t.lazy(() => (__telefunc_t.map(__telefunc_t.string, __telefunc_type7)));
      const __telefunc_type1 = __telefunc_t.lazy(() => (__telefunc_t.map(__telefunc_t.const("x"), __telefunc_t.nullable(__telefunc_t.number))));
      const __telefunc_type2 = __telefunc_t.lazy(() => (__telefunc_t.set(__telefunc_t.string)));
      const __telefunc_type3 = __telefunc_t.lazy(() => (__telefunc_t.set(__telefunc_t.bigint)));
      const __telefunc_type4 = __telefunc_t.lazy(() => (__telefunc_t.array(__telefunc_t.string)));
      const __telefunc_type5 = __telefunc_t.lazy(() => (__telefunc_t.tuple(__telefunc_t.string, __telefunc_t.number)));
      const __telefunc_type6 = __telefunc_t.lazy(() => (__telefunc_t.map(__telefunc_t.string, __telefunc_t.number)));
      const __telefunc_type7 = __telefunc_t.lazy(() => ({ "id": __telefunc_t.number }));
      __applyShield(onCollections, [__telefunc_type0, __telefunc_type1, __telefunc_type2, __telefunc_type3, __telefunc_type4, __telefunc_type5, __telefunc_t.or(__telefunc_type2, __telefunc_type6)]);
      "
    `)
  })

  it('union → or()', async () => {
    const code = `export function onUnion(a: string | number) {}`
    expect(await testGenerateShield(code)).toMatchInlineSnapshot(`
      "import { __applyShield, shield as __telefunc_shield, __applyReturnShields, __applyArgumentShields } from "telefunc";
      const __telefunc_t = __telefunc_shield.type;
      __applyShield(onUnion, [__telefunc_t.or(__telefunc_t.string, __telefunc_t.number)]);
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
      __applyShield(onLiteral, [__telefunc_t.or(__telefunc_t.const("x"), __telefunc_t.const("y")), __telefunc_t.const(42), __telefunc_t.const(true)]);
      "
    `)
  })

  it('void top-level arg → accepts only `undefined`', async () => {
    const code = `export function onVoidArg(a: void) {}`
    expect(await testGenerateShield(code)).toMatchInlineSnapshot(`
      "import { __applyShield, shield as __telefunc_shield, __applyReturnShields, __applyArgumentShields } from "telefunc";
      const __telefunc_t = __telefunc_shield.type;
      __applyShield(onVoidArg, [__telefunc_t.optional(__telefunc_t.never)]);
      "
    `)
  })

  it('array arg → array(), and the return of its callbacks is shielded', async () => {
    const code = `export function onArray(cbs: Array<() => void>) {}`
    expect(await testGenerateShield(code)).toMatchInlineSnapshot(`
      "import { __applyShield, shield as __telefunc_shield, __applyReturnShields, __applyArgumentShields } from "telefunc";
      const __telefunc_t = __telefunc_shield.type;
      const __telefunc_type0 = __telefunc_t.lazy(() => (__telefunc_t.array(__telefunc_t.function)));
      __applyShield(onArray, [__telefunc_type0]);
      const __telefunc_passed0 = { fields: { "0": () => __telefunc_passed1 }, others: [] };
      const __telefunc_passed1 = { fields: {}, others: [() => __telefunc_passed2] };
      const __telefunc_passed2 = { shields: { return: [__telefunc_t.any] } };
      __applyArgumentShields(onArray, __telefunc_passed0);
      "
    `)
  })

  it('class instance arg is expanded structurally for the main shield', async () => {
    const code = `class Foo { x = 1 }
export function onClassArg(foo: Foo) {}`
    expect(await testGenerateShield(code)).toMatchInlineSnapshot(`
      "import { __applyShield, shield as __telefunc_shield, __applyReturnShields, __applyArgumentShields } from "telefunc";
      const __telefunc_t = __telefunc_shield.type;
      const __telefunc_type0 = __telefunc_t.lazy(() => ({ "x": __telefunc_t.number }));
      __applyShield(onClassArg, [__telefunc_type0]);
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
      __applyShield(onAsyncCb, [__telefunc_t.function]);
      const __telefunc_passed0 = { fields: { "0": () => __telefunc_passed2 }, others: [] };
      const __telefunc_passed1 = { fields: { "0": () => __telefunc_passed3 }, others: [] };
      const __telefunc_passed2 = { shields: { return: [__telefunc_t.number] } };
      const __telefunc_passed3 = { shields: { return: [__telefunc_t.number] } };
      __applyArgumentShields(onSyncCb, __telefunc_passed0);
      __applyArgumentShields(onAsyncCb, __telefunc_passed1);
      "
    `)
  })

  it('callback parameters are ignored on the arg side — only its return type is shielded', async () => {
    const code = `export function onCbParams(cb: (a: string, b: number) => Promise<boolean>) {}`
    expect(await testGenerateShield(code)).toMatchInlineSnapshot(`
      "import { __applyShield, shield as __telefunc_shield, __applyReturnShields, __applyArgumentShields } from "telefunc";
      const __telefunc_t = __telefunc_shield.type;
      __applyShield(onCbParams, [__telefunc_t.function]);
      const __telefunc_passed0 = { fields: { "0": () => __telefunc_passed1 }, others: [] };
      const __telefunc_passed1 = { shields: { return: [__telefunc_t.boolean] } };
      __applyArgumentShields(onCbParams, __telefunc_passed0);
      "
    `)
  })

  it('callback returning an object containing another callable — return shielded flat, no deep recurse', async () => {
    const code = `export function onCbNestedReturn(cb: () => Promise<{ inner: () => void }>) {}`
    expect(await testGenerateShield(code)).toMatchInlineSnapshot(`
      "import { __applyShield, shield as __telefunc_shield, __applyReturnShields, __applyArgumentShields } from "telefunc";
      const __telefunc_t = __telefunc_shield.type;
      const __telefunc_type0 = __telefunc_t.lazy(() => ({ "inner": __telefunc_t.function }));
      __applyShield(onCbNestedReturn, [__telefunc_t.function]);
      const __telefunc_passed0 = { fields: { "0": () => __telefunc_passed1 }, others: [] };
      const __telefunc_passed1 = { shields: { return: [__telefunc_type0] } };
      __applyArgumentShields(onCbNestedReturn, __telefunc_passed0);
      "
    `)
  })

  it('multiple callback args → fields "0" and "1"', async () => {
    const code = `export function onMultiCb(first: (a: number) => void, second: (b: string) => Promise<number>) {}`
    expect(await testGenerateShield(code)).toMatchInlineSnapshot(`
      "import { __applyShield, shield as __telefunc_shield, __applyReturnShields, __applyArgumentShields } from "telefunc";
      const __telefunc_t = __telefunc_shield.type;
      __applyShield(onMultiCb, [__telefunc_t.function, __telefunc_t.function]);
      const __telefunc_passed0 = { fields: { "0": () => __telefunc_passed1, "1": () => __telefunc_passed2 }, others: [] };
      const __telefunc_passed1 = { shields: { return: [__telefunc_t.any] } };
      const __telefunc_passed2 = { shields: { return: [__telefunc_t.number] } };
      __applyArgumentShields(onMultiCb, __telefunc_passed0);
      "
    `)
  })

  it('callback nested in an ANONYMOUS object arg → return shielded', async () => {
    const code = `export function onAnonOpts(opts: { onProgress: (n: number) => Promise<void> }) {}`
    expect(await testGenerateShield(code)).toMatchInlineSnapshot(`
      "import { __applyShield, shield as __telefunc_shield, __applyReturnShields, __applyArgumentShields } from "telefunc";
      const __telefunc_t = __telefunc_shield.type;
      const __telefunc_type0 = __telefunc_t.lazy(() => ({ "onProgress": __telefunc_t.function }));
      __applyShield(onAnonOpts, [__telefunc_type0]);
      const __telefunc_passed0 = { fields: { "0": () => __telefunc_passed1 }, others: [] };
      const __telefunc_passed1 = { fields: { "onProgress": () => __telefunc_passed2 }, others: [] };
      const __telefunc_passed2 = { shields: { return: [__telefunc_t.const(undefined)] } };
      __applyArgumentShields(onAnonOpts, __telefunc_passed0);
      "
    `)
  })

  it('optional callback, in an optional object → return shielded', async () => {
    const code = `export function onOptional(cb: (() => number) | null, opts?: { onProgress?: (n: number) => string }) {}`
    expect(await testGenerateShield(code)).toMatchInlineSnapshot(`
      "import { __applyShield, shield as __telefunc_shield, __applyReturnShields, __applyArgumentShields } from "telefunc";
      const __telefunc_t = __telefunc_shield.type;
      const __telefunc_type0 = __telefunc_t.lazy(() => ({ "onProgress": __telefunc_t.optional(__telefunc_t.function) }));
      __applyShield(onOptional, [__telefunc_t.nullable(__telefunc_t.function), __telefunc_t.optional(__telefunc_type0)]);
      const __telefunc_passed0 = { fields: { "0": () => __telefunc_passed1, "1": () => __telefunc_passed2 }, others: [] };
      const __telefunc_passed1 = { shields: { return: [__telefunc_t.number] } };
      const __telefunc_passed2 = { fields: { "onProgress": () => __telefunc_passed3 }, others: [] };
      const __telefunc_passed3 = { shields: { return: [__telefunc_t.string] } };
      __applyArgumentShields(onOptional, __telefunc_passed0);
      "
    `)
  })

  it('callback nested in a TUPLE arg → return shielded', async () => {
    const code = `export function onTupleArg(pair: [(n: number) => void, string]) {}`
    expect(await testGenerateShield(code)).toMatchInlineSnapshot(`
      "import { __applyShield, shield as __telefunc_shield, __applyReturnShields, __applyArgumentShields } from "telefunc";
      const __telefunc_t = __telefunc_shield.type;
      const __telefunc_type0 = __telefunc_t.lazy(() => (__telefunc_t.tuple(__telefunc_t.function, __telefunc_t.string)));
      __applyShield(onTupleArg, [__telefunc_type0]);
      const __telefunc_passed0 = { fields: { "0": () => __telefunc_passed1 }, others: [] };
      const __telefunc_passed1 = { fields: { "0": () => __telefunc_passed2 }, others: [] };
      const __telefunc_passed2 = { shields: { return: [__telefunc_t.any] } };
      __applyArgumentShields(onTupleArg, __telefunc_passed0);
      "
    `)
  })

  it('callback beside types that contain each other over countless paths', async () => {
    const filters = Array.from(
      { length: 27 },
      (_, i) => `type Filter${i} = { id?: number; next?: Filter${i + 1}; far?: Filter${i + 2} }`,
    )
    const code = `${filters.join('\n')}
type Filter27 = { id?: number }
type Filter28 = { id?: number }
export function onWide(a: { filter: Filter0; onProgress: () => Promise<string> }) {}`
    expect(await testGenerateShield(code)).toContain(
      'const __telefunc_passed1 = { fields: { "onProgress": () => __telefunc_passed2 }, others: [] };',
    )
  })

  it('callback nested in a NAMED interface arg → return shielded', async () => {
    const code = `interface NamedOpts { onProgress: (n: number) => void }
export function onNamedOpts(opts: NamedOpts) {}`
    expect(await testGenerateShield(code)).toMatchInlineSnapshot(`
      "import { __applyShield, shield as __telefunc_shield, __applyReturnShields, __applyArgumentShields } from "telefunc";
      const __telefunc_t = __telefunc_shield.type;
      const __telefunc_type0 = __telefunc_t.lazy(() => ({ "onProgress": __telefunc_t.function }));
      __applyShield(onNamedOpts, [__telefunc_type0]);
      const __telefunc_passed0 = { fields: { "0": () => __telefunc_passed1 }, others: [] };
      const __telefunc_passed1 = { fields: { "onProgress": () => __telefunc_passed2 }, others: [] };
      const __telefunc_passed2 = { shields: { return: [__telefunc_t.any] } };
      __applyArgumentShields(onNamedOpts, __telefunc_passed0);
      "
    `)
  })
})

describe('return sub-shields — values flowing out of a telefunction', () => {
  it('telefunction returning a callable directly → the callback parameter shields as `args`', async () => {
    const code = `export function onReturnsCb(): (a: string, b: number) => Promise<boolean> { return async () => true }`
    expect(await testGenerateShield(code)).toMatchInlineSnapshot(`
      "import { __applyShield, shield as __telefunc_shield, __applyReturnShields, __applyArgumentShields } from "telefunc";
      const __telefunc_t = __telefunc_shield.type;
      __applyShield(onReturnsCb, []);
      const __telefunc_returned0 = { shields: { args: [__telefunc_t.string, __telefunc_t.number] } };
      __applyReturnShields(onReturnsCb, __telefunc_returned0);
      "
    `)
  })

  it('type parameters of returned and passed functions → their constraints', async () => {
    const code = `interface Row { id: number }
export function onGeneric(cb: <K extends keyof Row>(key: K) => Pick<Row, K>) {
  return { onPatch: <K extends keyof Row>(patch: Pick<Row, K>, by: K) => {} }
}`
    expect(await testGenerateShield(code)).toMatchInlineSnapshot(`
      "import { __applyShield, shield as __telefunc_shield, __applyReturnShields, __applyArgumentShields } from "telefunc";
      const __telefunc_t = __telefunc_shield.type;
      const __telefunc_type0 = __telefunc_t.lazy(() => ({ "id": __telefunc_t.number }));
      __applyShield(onGeneric, [__telefunc_t.function]);
      const __telefunc_returned0 = { fields: { "onPatch": () => __telefunc_returned1 }, others: [] };
      const __telefunc_returned1 = { shields: { args: [__telefunc_type0, __telefunc_t.const("id")] } };
      __applyReturnShields(onGeneric, __telefunc_returned0);
      const __telefunc_passed0 = { fields: { "0": () => __telefunc_passed1 }, others: [] };
      const __telefunc_passed1 = { shields: { return: [__telefunc_type0] } };
      __applyArgumentShields(onGeneric, __telefunc_passed0);
      "
    `)
  })

  it('return object containing a callable → field "cb"', async () => {
    const code = `export function onReturnsObj(): { cb: () => Promise<number> } { return { cb: async () => 1 } }`
    expect(await testGenerateShield(code)).toMatchInlineSnapshot(`
      "import { __applyShield, shield as __telefunc_shield, __applyReturnShields, __applyArgumentShields } from "telefunc";
      const __telefunc_t = __telefunc_shield.type;
      __applyShield(onReturnsObj, []);
      const __telefunc_returned0 = { fields: { "cb": () => __telefunc_returned1 }, others: [] };
      const __telefunc_returned1 = { shields: { args: [] } };
      __applyReturnShields(onReturnsObj, __telefunc_returned0);
      "
    `)
  })

  it('return tuple containing a callable → field "0"', async () => {
    const code = `export function onReturnsTuple(): [() => Promise<string>, number] { return [async () => 'x', 1] }`
    expect(await testGenerateShield(code)).toMatchInlineSnapshot(`
      "import { __applyShield, shield as __telefunc_shield, __applyReturnShields, __applyArgumentShields } from "telefunc";
      const __telefunc_t = __telefunc_shield.type;
      __applyShield(onReturnsTuple, []);
      const __telefunc_returned0 = { fields: { "0": () => __telefunc_returned1 }, others: [] };
      const __telefunc_returned1 = { shields: { args: [] } };
      __applyReturnShields(onReturnsTuple, __telefunc_returned0);
      "
    `)
  })

  it('async telefunction return is unwrapped via Awaited before walking', async () => {
    const code = `export async function onAsyncReturn(): Promise<{ cb: () => Promise<string> }> { return { cb: async () => 'x' } }`
    expect(await testGenerateShield(code)).toMatchInlineSnapshot(`
      "import { __applyShield, shield as __telefunc_shield, __applyReturnShields, __applyArgumentShields } from "telefunc";
      const __telefunc_t = __telefunc_shield.type;
      __applyShield(onAsyncReturn, []);
      const __telefunc_returned0 = { fields: { "cb": () => __telefunc_returned1 }, others: [] };
      const __telefunc_returned1 = { shields: { args: [] } };
      __applyReturnShields(onAsyncReturn, __telefunc_returned0);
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
      __applyShield(onShared, []);
      const __telefunc_returned0 = { fields: { "next": () => __telefunc_returned0, "onEvent": () => __telefunc_returned2 }, others: [] };
      const __telefunc_returned1 = { fields: { "a": () => __telefunc_returned3, "b": () => __telefunc_returned3 }, others: [] };
      const __telefunc_returned2 = { shields: { args: [__telefunc_t.string] } };
      const __telefunc_returned3 = { fields: { "cb": () => __telefunc_returned4 }, others: [] };
      const __telefunc_returned4 = { shields: { args: [] } };
      __applyReturnShields(onNode, __telefunc_returned0);
      __applyReturnShields(onShared, __telefunc_returned1);
      "
    `)
  })

  it('a list of a union → `when` has the fields that tell its shapes apart', async () => {
    const code = `interface TextField { id: number; kind: 'text'; update(value: string): Promise<void> }
interface NumberField { id: number; kind: 'number'; update(value: number): Promise<void> }
export function onFields(): (TextField | NumberField)[] { return [] }`
    expect(await testGenerateShield(code)).toMatchInlineSnapshot(`
      "import { __applyShield, shield as __telefunc_shield, __applyReturnShields, __applyArgumentShields } from "telefunc";
      const __telefunc_t = __telefunc_shield.type;
      __applyShield(onFields, []);
      const __telefunc_returned0 = { fields: {}, others: [() => __telefunc_returned1] };
      const __telefunc_returned1 = { shapes: [{ when: { "kind": __telefunc_t.const("text") }, place: () => __telefunc_returned2 }, { when: { "kind": __telefunc_t.const("number") }, place: () => __telefunc_returned3 }] };
      const __telefunc_returned2 = { fields: { "update": () => __telefunc_returned4 }, others: [] };
      const __telefunc_returned3 = { fields: { "update": () => __telefunc_returned5 }, others: [] };
      const __telefunc_returned4 = { shields: { args: [__telefunc_t.string] } };
      const __telefunc_returned5 = { shields: { args: [__telefunc_t.number] } };
      __applyReturnShields(onFields, __telefunc_returned0);
      "
    `)
  })

  it('an overloaded function → the arguments of each overload', async () => {
    const code = `interface Watch { (event: 'count', limit: number): void; (event: 'name', prefix: string): void }
export function onWatch(): { watch: Watch } { throw new Error('unavailable') }`
    expect(await testGenerateShield(code)).toMatchInlineSnapshot(`
      "import { __applyShield, shield as __telefunc_shield, __applyReturnShields, __applyArgumentShields } from "telefunc";
      const __telefunc_t = __telefunc_shield.type;
      __applyShield(onWatch, []);
      const __telefunc_returned0 = { fields: { "watch": () => __telefunc_returned1 }, others: [] };
      const __telefunc_returned1 = { shields: { args: __telefunc_t.or(__telefunc_t.tuple(__telefunc_t.const("count"), __telefunc_t.number), __telefunc_t.tuple(__telefunc_t.const("name"), __telefunc_t.string)) } };
      __applyReturnShields(onWatch, __telefunc_returned0);
      "
    `)
  })

  it('a callback in a mapped type is shielded', async () => {
    const code = `export async function onMapped(): Promise<Record<'cb', (value: { 'full-name': string }) => Promise<number>>> { throw new Error('unavailable') }`
    expect(await testGenerateShield(code)).toMatchInlineSnapshot(`
      "import { __applyShield, shield as __telefunc_shield, __applyReturnShields, __applyArgumentShields } from "telefunc";
      const __telefunc_t = __telefunc_shield.type;
      const __telefunc_type0 = __telefunc_t.lazy(() => ({ "full-name": __telefunc_t.string }));
      __applyShield(onMapped, []);
      const __telefunc_returned0 = { fields: { "cb": () => __telefunc_returned1 }, others: [] };
      const __telefunc_returned1 = { shields: { args: [__telefunc_type0] } };
      __applyReturnShields(onMapped, __telefunc_returned0);
      "
    `)
  })

  it('a method picked from a class is shielded, as any object can have it', async () => {
    const code = `class Todos { async remove(id: number) {} }
export async function onTodos(): Promise<Pick<Todos, 'remove'>> { return new Todos() }`
    expect(await testGenerateShield(code)).toMatchInlineSnapshot(`
      "import { __applyShield, shield as __telefunc_shield, __applyReturnShields, __applyArgumentShields } from "telefunc";
      const __telefunc_t = __telefunc_shield.type;
      __applyShield(onTodos, []);
      const __telefunc_returned0 = { fields: { "remove": () => __telefunc_returned1 }, others: [] };
      const __telefunc_returned1 = { shields: { args: [__telefunc_t.number] } };
      __applyReturnShields(onTodos, __telefunc_returned0);
      "
    `)
  })

  it('a field that can be anything, beside others that are callables → the field has no shield', async () => {
    const code = `export async function onRun(done: Function, ...steps: ((n: number) => Promise<number>)[]) {}`
    expect(await testGenerateShield(code)).toMatchInlineSnapshot(`
      "import { __applyShield, shield as __telefunc_shield, __applyReturnShields, __applyArgumentShields } from "telefunc";
      const __telefunc_t = __telefunc_shield.type;
      __applyShield(onRun, __telefunc_t.openTuple([__telefunc_t.function], __telefunc_t.function, []));
      const __telefunc_passed0 = { fields: { "0": () => ({}) }, others: [() => __telefunc_passed1] };
      const __telefunc_passed1 = { shields: { return: [__telefunc_t.number] } };
      __applyArgumentShields(onRun, __telefunc_passed0);
      "
    `)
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
      const __telefunc_returned0 = { shields: { value: [__telefunc_t.number] } };
      __applyReturnShields(onBoxReturn, __telefunc_returned0);
      "
    `)
  })

  it('marker with multiple entries → grouped in one place', async () => {
    const code = `import type { TELEFUNC_SHIELDS } from './shieldKey.js'
type Multi = { readonly [TELEFUNC_SHIELDS]: { a: string; b: number; c: boolean } }
export function onMultiMarker(arg: Multi) {}`
    expect(await testGenerateShield(code)).toMatchInlineSnapshot(`
      "import { __applyShield, shield as __telefunc_shield, __applyReturnShields, __applyArgumentShields } from "telefunc";
      const __telefunc_t = __telefunc_shield.type;
      const __telefunc_type0 = __telefunc_t.lazy(() => (__telefunc_t.nonNullish));
      __applyShield(onMultiMarker, [__telefunc_type0]);
      const __telefunc_passed0 = { fields: { "0": () => __telefunc_passed1 }, others: [] };
      const __telefunc_passed1 = { shields: { a: [__telefunc_t.string], b: [__telefunc_t.number], c: [__telefunc_t.boolean] } };
      __applyArgumentShields(onMultiMarker, __telefunc_passed0);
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
      const __telefunc_passed0 = { fields: { "0": () => __telefunc_passed1 }, others: [] };
      const __telefunc_passed1 = { shields: { return: [__telefunc_t.gizmo] } };
      __applyArgumentShields(onGizmoCb, __telefunc_passed0);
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
      const __telefunc_returned0 = { shields: { args: [] } };
      __applyReturnShields(onBoth, __telefunc_returned0);
      const __telefunc_passed0 = { fields: { "0": () => __telefunc_passed1 }, others: [] };
      const __telefunc_passed1 = { shields: { return: [__telefunc_t.any] } };
      __applyArgumentShields(onBoth, __telefunc_passed0);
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
      const __telefunc_passed0 = { fields: { "0": () => __telefunc_passed1 }, others: [] };
      const __telefunc_passed1 = { shields: { return: [__telefunc_t.any] } };
      __applyArgumentShields(onWithCb, __telefunc_passed0);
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

  it('module with no function exports → no code', async () => {
    const code = `export const x = 1
export type Y = string`
    expect(await testGenerateShield(code)).toBe('')
  })
})

describe('generated checks', () => {
  const nest = (innermost: string, levels: number) =>
    `${'{ child: '.repeat(levels)}${innermost}${", type: 'a' }".repeat(levels)}`
  const writeLink = (i: number) => `
interface A${i} { child: Link${i + 1}; type: 'a' }
interface B${i} { child: Link${i + 1}; type: 'b' }
type Link${i} = A${i} | B${i}`
  // Each entry of `accepted` and `refused` is the TypeScript code of a list of arguments
  const checks: Check[] = [
    {
      name: 'recursive types',
      code: `type Json = string | number | boolean | null | Json[] | { [key: string]: Json }
interface Comment { text: string; replyTo?: Comment; replies: Comment[] }
export function onCall(a: Json, b: Comment) {}`,
      accepted: ["{ a: [1, { b: null }] }, { text: 'a', replies: [{ text: 'b', replies: [] }] }"],
      refused: [
        "{ a: [1, { b: undefined }] }, { text: 'a', replies: [] }",
        "null, { text: 'a', replies: [{ text: 1, replies: [] }] }",
      ],
    },
    {
      name: 'a union nested 50 levels deep, once per level',
      code: `type Node = { child?: Node; type: 'a' } | { child?: Node; type: 'b' }
export function onCall(a: Node) {}`,
      accepted: [nest("{ type: 'b' }", 50)],
      refused: [nest("{ type: 'c' }", 50)],
    },
    {
      name: 'a chain of 20 types, each a union that contains the next one',
      code: `${Array.from({ length: 20 }, (_, i) => writeLink(i)).join('')}
type Link20 = { type: 'a' } | { type: 'b' }
export function onCall(a: Link0) {}`,
      accepted: [nest("{ type: 'b' }", 20)],
      refused: [nest("{ type: 'c' }", 20)],
    },
    {
      name: 'rest parameters and tuples',
      code: `export function onCall(a: [string, ...number[]], ...b: [boolean, ...string[]]) {}`,
      accepted: ["['a'], true", "['a', 1, 2], true, 'b', 'c'"],
      refused: ['[1], true', "['a', 'b'], true", "['a']", "['a'], true, 1"],
    },
    {
      name: 'optional and default parameters',
      code: `export function onCall(a: string, b?: string, c: number = 1) {}`,
      accepted: ["'a'", "'a', undefined, 2", "'a', 'b', undefined"],
      refused: ['', "'a', 1", "'a', 'b', 'c'", "'a', 'b', null"],
    },
    {
      name: 'elements after a rest element',
      code: `export function onCall(a: [...number[], string], ...b: [string, ...number[], boolean, 'end']) {}`,
      accepted: ["['kg'], 'a', true, 'end'", "[1, 2, 'kg'], 'a', 1, 2, true, 'end'"],
      refused: [
        "[1, 2], 'a', true, 'end'",
        "['kg', 1], 'a', true, 'end'",
        "['kg'], 'a', 1, 'end'",
        "['kg'], 'a', true, 1, 'end'",
        "['kg'], 'a'",
      ],
    },
    {
      name: 'generic and alternative rest parameters',
      code: `export function onCall<T extends string[]>(...args: [1, ...T] | [2]) {}`,
      typeArguments: '<string[]>',
      accepted: ["1, 'a', 'b'", '2'],
      refused: ['', '1, 2', "2, 'a'"],
    },
    {
      name: 'readonly rest parameters',
      code: `export function onCall<T extends readonly string[]>(...a: T) {}`,
      accepted: ['', "'a', 'b'"],
      refused: ['1', "'a', 1"],
    },
    {
      name: 'one of two functions',
      code: `declare const isTest: boolean
const send = async (to: string, text?: string) => ({ id: 1 })
const sendFake = async (to: string) => ({ ok: true })
export const onCall = isTest ? sendFake : send`,
      accepted: ["'a'", "'a', 'b'"],
      refused: ['', '1', "'a', 1"],
    },
    {
      name: 'overloads',
      code: `export function onCall(a: string): void
export function onCall(a: number, b?: boolean): void
export function onCall(a: unknown, b?: unknown) {}`,
      accepted: ["'a'", '1', '1, true'],
      refused: ['', 'true', "'a', true", "1, 'a'"],
    },
    {
      name: 'generic tuples',
      code: `export function onCall<T extends [string, number?]>(a: [1, ...T], ...b: [boolean, ...T]) {}`,
      typeArguments: '<[string, number?]>',
      accepted: ["[1, 'a'], true, 'b'", "[1, 'a', 1], true, 'b', 2"],
      refused: ["[1, 'a'], true", "[1], true, 'b'", "[1, 2, 'a'], true, 'b'", "[1, 'a'], true, 'b', 2, 3"],
    },
    {
      name: 'type parameters, as their constraints',
      code: `interface Row { id: number; name: string }
export function onCall<K extends keyof Row, C extends string, T extends Row>(
  a: Pick<Row, K>, b: Record<C, number>, c: T[], d: keyof T,
) {}`,
      typeArguments: '<keyof Row, string, Row>',
      accepted: ["{ id: 1, name: 'a' }, { x: 1 }, [{ id: 1, name: 'a' }], 'name'"],
      refused: [
        "{ id: 1, name: { $ne: 1 } }, {}, [], 'name'",
        "{ admin: true }, {}, [], 'name'",
        "'a', {}, [], 'name'",
        "{ id: 1, name: 'a' }, { x: 'a' }, [], 'name'",
        "{ id: 1, name: 'a' }, 'a', [], 'name'",
        "{ id: 1, name: 'a' }, {}, [], 'name; DROP TABLE'",
      ],
    },
    {
      name: 'types that extend Map and Set',
      code: `interface Scores extends Map<string, number> {}
interface Ids extends ReadonlySet<number> {
  forEach(visit: (id: number) => void): void
  forEach(visit: (id: number, sameId: number, ids: ReadonlySet<number>) => void, thisArg?: unknown): void
}
export function onCall(a: Scores, b: Ids) {}`,
      accepted: ["new Map([['a', 1]]), new Set([1])"],
      refused: ["new Map([['a', 'b']]), new Set([1])", "new Map(), new Set(['a'])"],
    },
    {
      name: 'an index signature, alone and with fields',
      code: `export function onCall(a: Record<string, number>, b: { id: string; [key: string]: unknown }) {}`,
      accepted: ["{ x: 1 }, { id: 'a', y: [1] }"],
      refused: ["{ x: 'a' }, { id: 'a' }", '{}, { id: 1 }', '{}, { y: 1 }'],
    },
    {
      name: 'branded and template literal types',
      code: `type UserId = string & { __brand: 'UserId' }
type Email = \`\${string}@\${string}.\${string}\`
export function onCall(a: UserId, b: \`tool-\${string}\`, c: \`\${number}px\`, d?: Email) {}`,
      accepted: ["'a' as UserId, 'tool-', '1.5px'", "'a' as UserId, 'tool-x', '-1px', 'a@b.c.d'"],
      refused: [
        "1, 'tool-x', '1px'",
        "'a' as UserId, 'tool', '1px'",
        "'a' as UserId, 'tool-x', 'px'",
        "'a' as UserId, 'tool-x', 'apx'",
        "'a' as UserId, 'tool-x', '1px', 'a.b@c'",
      ],
    },
    {
      name: 'placeholders side by side in a template literal type',
      code: 'export function onCall(a: `id-${number}${number}-end`, b: `${string}${number}`) {}',
      accepted: ["'id-12-end', 'a1'"],
      refused: ["'id-xx-end', 'a1'", "'id-1-end', 'a1'", "'id-12-end', 'ab'"],
    },
    {
      name: 'a bigint in a template literal type',
      code: 'export function onCall(a: `id-${bigint}`) {}',
      accepted: ["'id-0'", "'id--12'", "'id-0x1f'", `'id-${'9'.repeat(310)}'`],
      refused: ["'id-'", "'id-1.5'", "'id-1n'"],
    },
    {
      name: 'strings and keys with special characters',
      code: String.raw`export function onCall(a: "it's" | 'back\\slash' | 'line\nbreak', b: { 5: 1; 'x-"y"': 1; __proto__: 1 }) {}`,
      accepted: [
        `"it's", { 5: 1, 'x-"y"': 1, ['__proto__']: 1 }`,
        String.raw`'back\\slash', { 5: 1, 'x-"y"': 1, ['__proto__']: 1 }`,
        String.raw`'line\nbreak', { 5: 1, 'x-"y"': 1, ['__proto__']: 1 }`,
      ],
      refused: [`"it's", { 5: 1, 'x-"y"': 1, ['__proto__']: 2 }`],
    },
    {
      name: '{}, object, type parameters and never',
      code: `export function onCall<T>(a: {}, b: object, c: T, d?: never) {}`,
      accepted: ["{ x: 1 }, [1], 'a'", "'a', {}, null"],
      refused: ['null, {}, 1', "{}, 'a', 1", '{}, {}, 1, 1'],
    },
  ]

  it('TypeScript accepts and refuses the same arguments', () => {
    const project = new Project({
      compilerOptions: { strict: true, skipLibCheck: true, target: ts.ScriptTarget.ESNext },
      useInMemoryFileSystem: true,
    })
    for (const check of checks) project.createSourceFile(`${check.name}.ts`, writeCalls(check))
    expect(project.formatDiagnosticsWithColorAndContext(project.getPreEmitDiagnostics())).toBe('')
  }, 30_000)

  it.each(checks)('$name', async ({ code, accepted, refused }) => {
    const onCall = () => {}
    const shieldCode = (await testGenerateShield(code)).replace(/^import .*$/m, '')
    const { __applyShield, shield } = telefunc
    new Function('__applyShield', '__telefunc_shield', 'onCall', shieldCode)(__applyShield, shield, onCall)
    for (const args of accepted) expect(shieldApply(onCall, evaluate(args)), args).toBe(true)
    for (const args of refused) expect(shieldApply(onCall, evaluate(args)), args).toBeTypeOf('string')
  })
})

type Check = { name: string; code: string; typeArguments?: string; accepted: string[]; refused: string[] }

function writeCalls({ code, typeArguments = '', accepted, refused }: Check): string {
  const writeCall = (args: string) => `onCall${typeArguments}(${args})`
  const refusedCalls = refused.map((args) => `// @ts-expect-error\n${writeCall(args)}`)
  return [code, ...accepted.map(writeCall), ...refusedCalls].join('\n')
}

function evaluate(args: string): unknown[] {
  return new Function(ts.transpile(`return [${args}]`, { target: ts.ScriptTarget.ESNext }))()
}
