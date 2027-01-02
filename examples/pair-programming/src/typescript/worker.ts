// TypeScript's own language service, in a worker, so that checking a program never delays a key press.
import { createSystem, createVirtualTypeScriptEnvironment } from '@typescript/vfs'
import { createWorker } from '@valtown/codemirror-ts/worker'
import { expose } from 'comlink'
import ts from 'typescript'

// What the language itself has, without a browser's page: the program runs without one
const libs = import.meta.glob<string>('/node_modules/typescript/lib/lib.{es*,decorators*}.d.ts', {
  query: '?raw',
  import: 'default',
  eager: true,
})
const GLOBALS = `
declare const console: Record<'log' | 'info' | 'warn' | 'error' | 'debug', (...values: unknown[]) => void>
declare function setTimeout(callback: (...args: any[]) => void, ms?: number): number
declare function clearTimeout(id?: number): void
declare function setInterval(callback: (...args: any[]) => void, ms?: number): number
declare function clearInterval(id?: number): void
declare function structuredClone<T>(value: T): T
`

expose(
  createWorker(() => {
    const files = new Map(Object.entries(libs).map(([path, text]) => [path.replace(/^.*\//, '/'), text]))
    files.set('/globals.d.ts', GLOBALS)
    return createVirtualTypeScriptEnvironment(createSystem(files), ['/globals.d.ts'], ts, {
      target: ts.ScriptTarget.ESNext,
      lib: ['lib.esnext.d.ts'],
      // Each problem's code is a module, so that two of them can use the same names
      moduleDetection: ts.ModuleDetectionKind.Force,
      module: ts.ModuleKind.ESNext,
      strict: true,
    })
  }),
)
