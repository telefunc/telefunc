import { expect, it, vi } from 'vitest'
import { isLazyBlob, isLazyFile, LazyBlob, LazyFile } from './LazyFile.js'

function stream(): ReadableStream<Uint8Array<ArrayBuffer>> {
  return new ReadableStream({
    start(controller) {
      controller.enqueue(new Uint8Array([97, 98]))
      controller.enqueue(new Uint8Array([99, 100]))
      controller.close()
    },
  })
}

it('gives streaming files, blobs and slices their native and lazy brands', () => {
  const file = new LazyFile(4, '', 'file.txt', 0, stream)
  const blob = new LazyBlob(4, '', stream)

  for (const value of [file, blob, file.slice(1, 3), blob.slice(1, 3), file.slice(0, 0), blob.slice(0, 0)]) {
    expect(value instanceof File).toBe(value === file)
    expect(value instanceof Blob).toBe(true)
    expect(value instanceof LazyFile).toBe(value === file)
    expect(value instanceof LazyBlob).toBe(true)
    expect(isLazyFile(value)).toBe(value === file)
    expect(isLazyBlob(value)).toBe(true)
    for (const method of ['arrayBuffer', 'bytes', 'text', 'slice'] as const) {
      expect([
        Object.hasOwn(value, method),
        Object.getOwnPropertyDescriptor(Object.getPrototypeOf(value), method),
      ]).toEqual([false, expect.objectContaining({ value: value[method], enumerable: false })])
    }
  }
})

it('preserves metadata before opening the stream', () => {
  const getStream = vi.fn(stream)
  const file = new LazyFile(0, 'Text/Plain', 'note.txt', 0, getStream)
  const blob = new LazyBlob(4, 'Text/Plain', getStream)
  expect(file.size).toBe(0)
  expect(file.type).toBe('Text/Plain')
  expect(file.name).toBe('note.txt')
  expect(file.lastModified).toBe(0)
  expect(file.webkitRelativePath).toBe('')
  expect(blob.size).toBe(4)
  expect(blob.type).toBe('Text/Plain')
  const slice = blob.slice(1, 3, 'Text/X-Slice')
  expect(slice.size).toBe(2)
  expect(slice.type).toBe('Text/X-Slice')
  expect(getStream).not.toHaveBeenCalled()
})

it('reads the source once through stream, bytes, arrayBuffer or text', async () => {
  const getStream = vi.fn(stream)
  const file = new LazyFile(4, '', 'file.txt', 0, getStream)
  expect(await new Response(file.stream()).text()).toBe('abcd')
  await expect(file.text()).rejects.toThrow()

  const blob = new LazyBlob(4, '', getStream)
  expect(await blob.bytes()).toEqual(new Uint8Array([97, 98, 99, 100]))
  expect(() => blob.stream()).toThrow()

  const other = new LazyFile(4, '', 'file.txt', 0, getStream)
  expect(new Uint8Array(await other.arrayBuffer())).toEqual(new Uint8Array([97, 98, 99, 100]))
  await expect(other.bytes()).rejects.toThrow()
  expect(getStream).toHaveBeenCalledTimes(3)
})

it('consumes the parent for a non-empty slice and leaves it readable for an empty slice', async () => {
  const file = new LazyFile(4, '', 'file.txt', 0, stream)
  expect(await file.slice(0, 0).text()).toBe('')
  expect(await file.slice(1, -1).text()).toBe('bc')
  await expect(file.arrayBuffer()).rejects.toThrow()

  const blob = new LazyBlob(4, '', stream)
  expect(await blob.slice(0, 0).text()).toBe('')
  expect(await blob.text()).toBe('abcd')
})
