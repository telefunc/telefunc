export { withoutContext }

import { invokeChannelListener } from 'telefunc/__internal'

/** One user's edit runs functions that other users' calls passed, which must not see that user's `getContext()`. */
function withoutContext<T>(callback: () => T | Promise<T>): Promise<T> {
  return new Promise((resolve, reject) => {
    invokeChannelListener(async () => resolve(await callback()), [], reject)
  })
}
