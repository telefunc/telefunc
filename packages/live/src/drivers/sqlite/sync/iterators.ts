export { onFirstStep, whenDone }

import { assert } from '../../../util/assert.js'

/** `iterator`, telling `stepped` before its first step, which runs its statement: closed before, it closes through
 *  `close` and tells nothing more. */
function onFirstStep<T>(
  iterator: Iterator<T>,
  close: ((value?: unknown) => IteratorResult<T>) | undefined,
  stepped: () => void,
): Iterator<T> {
  let started = false
  const next = iterator.next.bind(iterator)
  const watchedClose = iterator.return?.bind(iterator)
  iterator.next = (...args: [] | [unknown]) => {
    if (!started) {
      started = true
      stepped()
    }
    return next(...args)
  }
  if (watchedClose)
    iterator.return = (value?: unknown) => {
      if (started) return watchedClose(value)
      assert(close)
      return close(value)
    }
  return iterator
}

/** `iterator`, telling `done` of each row it gives, and once, of how it ended: it ran out, was closed or failed. */
function whenDone<T>(
  iterator: Iterator<T>,
  done: { row: (row: T) => void; succeeded: () => void; failed: () => void },
): Iterator<T> {
  let running = true
  const end = (then: () => void) => {
    if (!running) return
    running = false
    then()
  }
  const next = iterator.next.bind(iterator)
  const close = iterator.return?.bind(iterator)
  iterator.next = (...args: [] | [unknown]) => {
    let result: IteratorResult<T>
    try {
      result = next(...args)
    } catch (err) {
      end(done.failed)
      throw err
    }
    if (result.done) end(done.succeeded)
    else done.row(result.value)
    return result
  }
  if (close)
    iterator.return = (value?: unknown) => {
      const result = close(value)
      end(done.succeeded)
      return result
    }
  return iterator
}
