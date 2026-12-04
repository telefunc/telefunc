import { TelefuncDurableObject as Worker, counters } from './worker.mjs'
export { default } from './worker.mjs'

export class TelefuncDurableObject extends Worker {
  telefuncBroadcastPublish(request) {
    counters.unary++
    return super.telefuncBroadcastPublish(request)
  }
  telefuncBroadcastForward(request) {
    counters.unary++
    counters.forwards++
    return super.telefuncBroadcastForward(request)
  }
  telefuncBroadcastDeliver(request) {
    counters.unary++
    counters.deliveries++
    return super.telefuncBroadcastDeliver(request)
  }
}
