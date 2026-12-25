export { createSourceGenerator }

/** What an async generator reads. */
type GeneratorSource = {
  next: () => Promise<IteratorResult<unknown>>
  /** Stops the source, which then settles a read in progress. */
  cancel: () => void
}

/** An async generator over `source`, which it cancels once it ends: on its own, or first thing on `return()`, so that a
 *  read in progress settles. */
function createSourceGenerator(source: GeneratorSource) {
  let onEnd: (() => void) | null = () => {}
  // An explicit `return()` ends it, then its `finally` would again.
  const end = () => {
    const ended = onEnd
    if (ended === null) return
    onEnd = null
    source.cancel()
    ended()
  }
  const generator = (async function* () {
    try {
      while (true) {
        const next = await source.next()
        if (next.done) return next.value
        yield next.value
      }
    } finally {
      end()
    }
  })()
  const origReturn = generator.return.bind(generator)
  generator.return = (...args: Parameters<(typeof generator)['return']>) => {
    end()
    return origReturn(...args)
  }
  return {
    value: generator,
    async close() {
      await generator.return(undefined)
    },
    onEnd(callback: () => void) {
      if (onEnd !== null) onEnd = callback
    },
  }
}
