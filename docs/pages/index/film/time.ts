export { clamp, lerp, glide, spring, typed }

function clamp(value: number) {
  return Math.min(1, Math.max(0, value))
}

function lerp(from: number, to: number, progress: number) {
  return from + (to - from) * progress
}

/** How a hand moves something: it speeds up, and slows down before it arrives */
function glide(progress: number) {
  const k = clamp(progress)
  return k * k * k * (10 - 15 * k + 6 * k * k)
}

/** How far a spring that doesn't bounce has come, `seconds` after it was let go */
function spring(seconds: number, stiffness: number) {
  if (seconds <= 0) return 0
  const x = stiffness * seconds
  return 1 - (1 + x) * Math.exp(-x)
}

/** The part of `text` that is there at `time`. Some letters come faster than others, as from a hand. */
function typed(text: string, from: number, to: number, time: number) {
  const position = clamp((time - from) / (to - from)) * text.length
  const unevenness = 0.7 * Math.sin(Math.floor(position) * 12.9898) * Math.sin(Math.floor(position) * 4.1)
  if (time >= to) return text
  return text.slice(0, Math.max(0, Math.round(position + unevenness)))
}
