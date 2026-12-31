export { glide }

/** Move a fraction of the distance left, at the same pace on fast and slow displays. */
function glide(step: (share: number) => boolean) {
  const reduced = matchMedia('(prefers-reduced-motion: reduce)')
  let last = 0
  let frame: number | undefined

  function tick(now: number) {
    frame = undefined
    const elapsed = Math.min(32, now - last)
    last = now
    let share = 1 - Math.exp(-elapsed / 65)
    if (reduced.matches) share = 1
    if (step(share)) start()
  }

  function start() {
    frame ??= requestAnimationFrame(tick)
  }

  function stop() {
    if (frame !== undefined) cancelAnimationFrame(frame)
  }

  return { start, stop }
}
