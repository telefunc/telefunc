import { describe, expect, it } from 'vitest'
import { toFileKey } from './toFileKey.js'

describe('toFileKey()', () => {
  it('returns the path relative to the root', () => {
    expect(toFileKey('/app/pages/todo.telefunc.ts', '/app')).toBe('/pages/todo.telefunc.ts')
    expect(toFileKey('/app/pages/todo.telefunc.ts', '/app/')).toBe('/pages/todo.telefunc.ts')
    expect(toFileKey('/todo.telefunc.ts', '/')).toBe('/todo.telefunc.ts')
  })

  it('accepts Windows paths', () => {
    expect(toFileKey('C:\\app\\pages\\todo.telefunc.ts', 'C:\\app')).toBe('/pages/todo.telefunc.ts')
    expect(toFileKey('C:/app/pages/todo.telefunc.ts', 'C:\\app\\')).toBe('/pages/todo.telefunc.ts')
  })

  it('refuses a file outside the root', () => {
    expect(() => toFileKey('/app2/todo.telefunc.ts', '/app')).toThrow('needs to live inside the root directory /app')
    expect(() => toFileKey('/todo.telefunc.ts', '/app')).toThrow('needs to live inside the root directory /app')
  })
})
