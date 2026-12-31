export { clamp, lerp, smooth, glide, spring, typed }

function clamp(value: number) {
  return Math.min(1, Math.max(0, value))
}

function lerp(from: number, to: number, progress: number) {
  return from + (to - from) * progress
}

/** From 0 to 1 as `value` goes from one number to the other */
function smooth(from: number, to: number, value: number) {
  const k = clamp((value - from) / (to - from))
  return k * k * (3 - 2 * k)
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
  // Nobody sees the rest of its way, and what doesn't move isn't drawn again.
  if (x > 14) return 1
  return 1 - (1 + x) * Math.exp(-x)
}

/** The part of `text` that is there at `time`. Some letters come faster than others, as from a hand. */
function typed(text: string, from: number, to: number, time: number) {
  if (time >= to) return text
  const position = clamp((time - from) / (to - from)) * text.length
  const written = Math.floor(position)
  const pause = Math.abs(Math.sin(written * 12.9898) * Math.sin(written * 4.1))
  return text.slice(0, written + Number(position - written > pause))
}
