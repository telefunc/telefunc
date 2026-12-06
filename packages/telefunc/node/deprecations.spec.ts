import { expect, it, onTestFinished, vi } from 'vitest'
import { transformSync, types } from '@babel/core'
import BabelPluginTelefunc from './babel/plugin.js'
import { config } from './server/serverConfig.js'

function spyOnWarnings() {
  const consoleWarn = vi.spyOn(console, 'warn').mockImplementation(() => {})
  onTestFinished(() => consoleWarn.mockRestore())
  return consoleWarn
}

it('warns once that `config.telefuncFiles` is deprecated, and still applies it', () => {
  const consoleWarn = spyOnWarnings()
  config.telefuncFiles = ['/app/hello.telefunc.mjs']
  config.telefuncFiles = ['/app/hello.telefunc.mjs', '/app/todo.telefunc.mjs']
  expect(config.telefuncFiles).toEqual(['/app/hello.telefunc.mjs', '/app/todo.telefunc.mjs'])
  expect(consoleWarn).toHaveBeenCalledOnce()
  expect(consoleWarn.mock.lastCall?.[0]).toContain('config.telefuncFiles')
})

it('warns once that `telefunc/babel` is deprecated, and still transforms `.telefunc.js` files', () => {
  const consoleWarn = spyOnWarnings()
  const result = transformSync('export async function hello() {}', {
    filename: '/app/hello.telefunc.js',
    root: '/app',
    configFile: false,
    babelrc: false,
    plugins: [BabelPluginTelefunc],
  })
  BabelPluginTelefunc({ types })
  expect(result?.code).toContain('__remoteTelefunctionCall')
  expect(consoleWarn).toHaveBeenCalledOnce()
  expect(consoleWarn.mock.lastCall?.[0]).toContain('telefunc/babel')
})
