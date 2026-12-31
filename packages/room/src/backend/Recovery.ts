export { Recovery }

import { Outage, type NotRunError } from 'telefunc/__internal'

// One step tries the store for everyone waiting. A refusal at the deadline ends just those calls.
class Recovery extends Outage {
  private readonly waiting = new Map<(retry: boolean) => void, number>()
  private timer?: ReturnType<typeof setTimeout>
  private next = Infinity

  constructor(readonly error: NotRunError) {
    super()
  }

  wait(until: number): Promise<boolean> {
    return new Promise((resolve) => {
      this.waiting.set(resolve, until)
      if (!this.timer) this.schedule(Math.min(until, performance.now() + this.nextDelay()))
      else if (until < this.next) this.schedule(until)
    })
  }

  private schedule(at: number): void {
    clearTimeout(this.timer)
    this.next = at
    const delay = Math.ceil(at - performance.now())
    this.timer = setTimeout(() => {
      const first = this.waiting.keys().next().value
      if (!first) return
      this.waiting.delete(first)
      first(true)
    }, delay)
  }

  settle(reached: boolean): void {
    clearTimeout(this.timer)
    this.timer = undefined
    const now = performance.now()
    let earliest = Infinity
    for (const [resume, until] of this.waiting) {
      if (reached || until <= now) {
        this.waiting.delete(resume)
        resume(reached)
      } else earliest = Math.min(earliest, until)
    }
    if (this.waiting.size) this.schedule(Math.min(earliest, now + this.nextDelay()))
  }
}
