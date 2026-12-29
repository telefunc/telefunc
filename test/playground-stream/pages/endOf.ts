export { endOf }

import { Abort } from 'telefunc/client'

/** What an `onClose()` or `onLeave()` got: `null`, `Abort(<its value>)`, or the error's name. */
function endOf(err: Error | null): string {
  if (err === null) return 'null'
  if (err instanceof Abort) return `Abort(${JSON.stringify(err.abortValue)})`
  return err.name
}
