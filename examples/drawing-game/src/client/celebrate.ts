export { celebrate }

/** Confetti from both sides, once, for the winner. Not for who prefers less motion. */
async function celebrate(colors: string[]): Promise<void> {
  const { default: confetti } = await import('canvas-confetti')
  // Its worker would need a hole in the page's Content-Security-Policy.
  const fire = confetti.create(undefined, { resize: true, useWorker: false })
  const burst = { particleCount: 70, colors, spread: 65, startVelocity: 48, ticks: 170, scalar: 1.15 }
  if (matchMedia('(prefers-reduced-motion: reduce)').matches) return
  for (const x of [0, 1]) {
    void fire({ ...burst, origin: { x, y: 0.75 }, angle: 60 + x * 60 })
  }
}
