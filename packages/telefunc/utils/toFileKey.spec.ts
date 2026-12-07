import { describe, expect, it } from 'vitest'
import { toFileKey } from './toFileKey.js'

describe('toFileKey()', () => {
  it('returns the path relative to the root, and refuses a file outside it', () => {
    expect(toFileKey('/app/pages/todo.telefunc.ts', '/app')).toBe('/pages/todo.telefunc.ts')
    expect(toFileKey('/app/pages/todo.telefunc.ts', '/app/')).toBe('/pages/todo.telefunc.ts')
    expect(toFileKey('/todo.telefunc.ts', '/')).toBe('/todo.telefunc.ts')
    expect(() => toFileKey('/app2/todo.telefunc.ts', '/app')).toThrow()
  })

  it('accepts Windows paths', () => {
    expect(toFileKey('C:\\app\\pages\\todo.telefunc.ts', 'C:\\app')).toBe('/pages/todo.telefunc.ts')
    expect(toFileKey('C:/app/pages/todo.telefunc.ts', 'C:\\app\\')).toBe('/pages/todo.telefunc.ts')
  })
})
