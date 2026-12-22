export { TaskEnd }

type TaskEndStages = {
  /** Sends the credit demands the task raised. */
  demands: () => void
  /** Sends the receipt owed past riding. */
  receipt: () => void
  /** Has the carrier send what it holds, the receipt owed riding it. */
  carrier: () => void
}

/** Runs a wire's stages in order as the task ends: its demands, its receipt, then its carrier.
 *  Work queued during the run runs in another microtask. */
class TaskEnd {
  private readonly stages: TaskEndStages
  private queued = false

  constructor(stages: TaskEndStages) {
    this.stages = stages
  }

  readonly touch = (): void => {
    if (this.queued) return
    this.queued = true
    queueMicrotask(this.run)
  }

  private readonly run = (): void => {
    this.queued = false
    const { demands, receipt, carrier } = this.stages
    demands()
    receipt()
    carrier()
  }
}
