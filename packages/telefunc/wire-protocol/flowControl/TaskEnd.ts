export { TaskEnd }

/** Flush demands, receipts and the carrier in order. Work queued during the flush runs in another microtask. */
class TaskEnd {
  private readonly parts: readonly (() => void)[]
  private queued = false

  constructor(parts: readonly (() => void)[]) {
    this.parts = parts
  }

  readonly touch = (): void => {
    if (this.queued) return
    this.queued = true
    queueMicrotask(this.run)
  }

  private readonly run = (): void => {
    this.queued = false
    for (const endTask of this.parts) endTask()
  }
}
