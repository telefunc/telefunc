export { telefunctions }
export type { Telefunctions }

import { Observable } from 'rxjs'

// Served by `new Telefunc({ telefunctions })` and called with `createClient()`: no module imports `@telefunc/rxjs`.
const telefunctions = {
  onClientObservable: async () =>
    new Observable<string>((subscriber) => {
      subscriber.next('a')
      subscriber.next('b')
      subscriber.complete()
    }),
}

type Telefunctions = typeof telefunctions
