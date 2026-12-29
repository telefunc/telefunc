import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { expect, it, onTestFinished } from 'vitest'
import loader from './loader.js'
import type { Loader } from './types.js'

it('gives webpack the error of a type that is missing, and the code once it is there', async () => {
  const directory = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), 'webpack-')))
  onTestFinished(() => fs.rmSync(directory, { recursive: true }))
  const write = (file: string, content: string) => fs.writeFileSync(path.join(directory, file), content)
  write('tsconfig.json', JSON.stringify({ compilerOptions: { types: [] } }))
  write('todo.ts', 'export type Todo = Missing')
  const code = `import type { Todo } from './todo'\nexport async function onSave(todo: Todo) {}`
  write('todo.telefunc.ts', code)

  const dependencies: string[] = []
  const load = () =>
    new Promise<string>((resolve, reject) => {
      const context: Loader = {
        _compiler: { name: 'server', context: directory },
        resource: path.join(directory, 'todo.telefunc.ts'),
        mode: 'development',
        async: () => (err, content) => {
          if (err) reject(err)
          else resolve(String(content))
        },
        addDependency: (file) => dependencies.push(file),
      }
      loader.call(context, code)
    })
  await expect(load()).rejects.toThrow("Cannot find name 'Missing'")
  expect(dependencies).toContain(path.join(directory, 'todo.ts'))
  write('todo.ts', 'export type Todo = { id: number }')
  expect(await load()).toContain('__setShields(')
}, 30_000)
