import { afterEach, beforeEach, expect, test, vi } from 'vitest'
import { getGlobalObject } from '../../../utils/getGlobalObject.js'
import * as telefuncFiles from '../runTelefunc/loadTelefuncFiles.js'
import { serve } from '../telefunc.js'
import { getContext, provideTelefuncContext } from './getContext.js'

beforeEach(() => {
  // Each test starts with a Worker's first request, before it has logged a warning.
  getGlobalObject('assert.ts', { alreadyLogged: new Set<string>() }).alreadyLogged.clear()
  vi.stubGlobal('Cloudflare', { compatibilityFlags: { enable_request_signal: false } })
})
afterEach(() => {
  vi.unstubAllGlobals()
  vi.restoreAllMocks()
})

async function call(onRead: () => unknown, context: object = {}) {
  const file = '/example.telefunc.ts'
  vi.spyOn(telefuncFiles, 'loadTelefuncFiles').mockResolvedValue({
    telefuncFilesAll: [file],
    telefuncFilesLoaded: { [file]: { onRead: async () => onRead() } },
  })
  const request = new Request('https://example.org/_telefunc', {
    method: 'POST',
    headers: { 'x-telefunc-request': 'txt' },
    body: JSON.stringify({ file, name: 'onRead', args: [] }),
  })
  const response = await serve({ request, context })
  expect(response.statusCode).toBe(200)
}

test.each(['signal', 'onClose'])('warns once on first use of context.%s with the flag off', async (firstUse) => {
  const warn = vi.spyOn(console, 'warn').mockImplementation(() => {})
  const closed = vi.fn()
  await call(
    () => {
      const context = getContext<{ user: string }>()
      const { onClose, user } = context
      expect(user).toBe('Ada')
      expect(warn).not.toHaveBeenCalled()
      if (firstUse === 'signal') {
        expect(context.signal.aborted).toBe(false)
      } else {
        onClose(closed)
      }
      expect(warn).toHaveBeenCalledWith(expect.stringContaining('2026-11-17'))
      expect(warn).toHaveBeenCalledWith(expect.stringContaining('enable_request_signal'))
      onClose(() => {})
      expect(context.signal.aborted).toBe(false)
    },
    { user: 'Ada' },
  )
  expect(warn).toHaveBeenCalledTimes(1)
  if (firstUse === 'onClose') expect(closed).toHaveBeenCalledOnce()
})

test('skips the warning during SSR', () => {
  const warn = vi.spyOn(console, 'warn').mockImplementation(() => {})
  provideTelefuncContext({}, () => {
    const { signal, onClose } = getContext()
    expect(signal.aborted).toBe(false)
    onClose(() => {})
  })
  expect(warn).not.toHaveBeenCalled()
})

test('user-provided lifecycle properties override the built-ins without warning', async () => {
  const warn = vi.spyOn(console, 'warn').mockImplementation(() => {})
  const signal = new AbortController().signal
  const onClose = vi.fn()
  await call(
    () => {
      expect(getContext().signal).toBe(signal)
      getContext().onClose(() => {})
    },
    { signal, onClose },
  )
  await call(() => {
    const context = getContext()
    context.signal = signal
    expect(context.signal).toBe(signal)
  })
  expect(onClose).toHaveBeenCalledOnce()
  expect(warn).not.toHaveBeenCalled()
})

test('uses both lifecycle APIs without a warning when the flag is enabled', async () => {
  vi.stubGlobal('Cloudflare', { compatibilityFlags: { enable_request_signal: true } })
  const warn = vi.spyOn(console, 'warn').mockImplementation(() => {})
  await call(() => {
    const { signal, onClose } = getContext()
    expect(signal.aborted).toBe(false)
    onClose(() => {})
  })
  expect(warn).not.toHaveBeenCalled()
})
