import { getExportList } from './getExportList.js'
import { expect, describe, it } from 'vitest'

const filePath = '/root/server/foo.telefunc.js'

describe('getExportList()', () => {
  it('returns the export list', () => {
    const src = [
      "import { db } from './db.js'",
      'export function onFoo() {}',
      'const sendBar = () => {}',
      'export { sendBar }',
      'export const onBaz = async () => db.query()',
    ].join('\n')
    expect(getExportList(src, filePath)).toEqual([
      { exportName: 'onFoo', localName: 'onFoo' },
      { exportName: 'sendBar', localName: 'sendBar' },
      { exportName: 'onBaz', localName: 'onBaz' },
    ])
  })

  it("re-exports are forbidden — there's no local binding the generated code could reference", () => {
    expect(() => getExportList("export { onFoo } from './x.js'", filePath)).toThrowError(
      "The telefunc file /root/server/foo.telefunc.js contains `export { onFoo } from './x.js'` which isn't supported",
    )
  })

  it('all re-export forms are caught', () => {
    const srcs = [
      "export { origName as onFoo } from './x.js'",
      "export * from './x.js'",
      "export * as ns from './x.js'",
      "export{onFoo}from'./x.js'",
    ]
    for (const src of srcs) {
      expect(() => getExportList(src, filePath), src).toThrowError("which isn't supported")
    }
  })

  it("type-only re-exports are fine — they're erased at compile time", () => {
    const src = ["export type { SomeType } from './x.js'", 'export function onFoo() {}'].join('\n')
    expect(getExportList(src, filePath)).toEqual([{ exportName: 'onFoo', localName: 'onFoo' }])
  })

  it('several names in one statement, types, and an overloaded function', () => {
    const src = [
      'export const { onA, b: onB } = getTelefunctions(), onC = async () => {}',
      'export { type Todo, onD as onE }',
      'export declare function onF(): void',
      'export function onG(id: string): Todo',
      'export function onG(id: number): Todo',
      'export function onG(id: unknown) {}',
    ].join('\n')
    const names = getExportList(src, '/root/server/foo.telefunc.ts').map(({ exportName }) => exportName)
    expect(names).toEqual(['onA', 'onB', 'onC', 'onE', 'onG'])
  })

  it('a file with JSX', () => {
    const src = [
      "export async function onInvite() { return send(<p>You're <b>invited</b></p>) }",
      'export async function onLeave() {}',
    ].join('\n')
    const names = getExportList(src, '/root/server/foo.telefunc.tsx').map(({ exportName }) => exportName)
    expect(names).toEqual(['onInvite', 'onLeave'])
  })
})
