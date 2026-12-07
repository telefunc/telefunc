export { createSourceGenerator }
export type { GeneratorSource }

type GeneratorSource = {
  next: () => Promise<IteratorResult<unknown>>
  /** Stops the source, so that a pending `next()` settles. */
  cancel: () => Promise<void>
  /** Calls `callback` once the source ends on its own. */
  onEnd?: (callback: () => void) => void
}

/** An async generator over `source`, which it cancels once: when it ends, and first thing on `return()` and `throw()`.
 *  Its `close()` keeps no reference to the generator, so the GC registry can hold it. */
function createSourceGenerator(source: GeneratorSource) {
  let ended = false
  let onEnd: (() => void) | undefined
  const end = () => {
    if (ended) return
    ended = true
    onEnd?.()
  }
  let cancelling: Promise<void> | undefined
  const close = async (): Promise<void> => {
    try {
      await (cancelling ??= source.cancel())
    } finally {
      end()
    }
  }
  source.onEnd?.(end)

  const generator = (async function* () {
    try {
      while (true) {
        const next = await source.next()
        if (next.done) return next.value
        yield next.value
      }
    } finally {
      await close()
    }
  })()
  closeFirst(generator, close)

  return {
    value: generator,
    close,
    onEnd(callback: () => void) {
      if (ended) callback()
      else onEnd = callback
    },
  }
}

// Outside createSourceGenerator(): `close()` must not share a scope with what keeps the generator.
function closeFirst(generator: AsyncGenerator<unknown>, close: () => Promise<void>): void {
  const origReturn = generator.return.bind(generator)
  const origThrow = generator.throw.bind(generator)
  generator.return = (value) => endAfterClosing(close, () => origReturn(value))
  generator.throw = (error) => endAfterClosing(close, () => origThrow(error))
}

async function endAfterClosing<T>(close: () => Promise<void>, endGenerator: () => Promise<T>): Promise<T> {
  const closed = close()
  try {
    return await endGenerator()
  } finally {
    await closed
  }
}
