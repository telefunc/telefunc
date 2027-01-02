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

  it('rejects re-exports', () => {
    const srcs = [
      "export { onFoo } from './x.js'",
      "export { origName as onFoo } from './x.js'",
      "export * from './x.js'",
      "export * as ns from './x.js'",
      "export{onFoo}from'./x.js'",
    ]
    for (const src of srcs) {
      expect(() => getExportList(src, filePath), src).toThrowError(
        `The telefunc file ${filePath} contains \`${src}\` which isn't supported`,
      )
    }
  })

  it("type-only re-exports are fine — they're erased at compile time", () => {
    const src = [
      "export type { SomeType } from './x.js'",
      "export { type Todo } from './x.js'",
      'export function onFoo() {}',
    ].join('\n')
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
      'export default function onH(id: string): Todo',
      'export default function onH(id: unknown) {}',
    ].join('\n')
    const names = getExportList(src, '/root/server/foo.telefunc.ts').map(({ exportName }) => exportName)
    expect(names).toEqual(['onA', 'onB', 'onC', 'onE', 'onG', 'default'])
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
