export { TaskEnd }

/** A wire's end of a task: what its parts owe as the task ends goes in one microtask, part by part in a fixed order, so
 *  that what one part hands goes with what the next sends: the credit demands, then the receipt owed, then the
 *  carrier's message. A part touched while they run has them run once more. */
class TaskEnd {
  private readonly parts: readonly (() => void)[]
  private queued = false

  /** `parts`: each part's `endTask`, in the order they run. */
  constructor(parts: readonly (() => void)[]) {
    this.parts = parts
  }

  /** The parts run as this task ends. */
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
