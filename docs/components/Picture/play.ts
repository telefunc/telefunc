export { createPicture, play, useReducedMotion }
export type { Picture, MotionPreference }

import { useEffect, useState } from 'react'
import type { Motion } from './motion'

/** How much later the next picture starts, in seconds */
const STAGGER = 0.45
/** How long a picture rests before it starts again */
const REST = 0.8

type Picture = ReturnType<typeof createPicture>
type MotionPreference = { reducedMotion: boolean | undefined }

function useReducedMotion() {
  const [reduced, setReduced] = useState<boolean>()
  useEffect(() => {
    const media = matchMedia('(prefers-reduced-motion: reduce)')
    const update = () => setReduced(media.matches)
    update()
    media.addEventListener('change', update)
    return () => media.removeEventListener('change', update)
  }, [])
  return reduced
}

/** @param duration How long it plays, in seconds: its last frame is also its first one */
function createPicture(duration: number) {
  const parts = new Map<SVGElement, Motion>()
  function move(at: Motion) {
    return {
      style: at(duration),
      ref(node: SVGElement | null) {
        if (node === null) return
        parts.set(node, at)
        return () => {
          parts.delete(node)
        }
      },
    }
  }
  function draw(time: number) {
    for (const [part, at] of parts) Object.assign(part.style, at(time))
  }
  return { duration, move, draw }
}

/** All pictures in view play in a loop, each a moment after the one before it. */
function play(drawings: SVGSVGElement[], pictures: Picture[], reducedMotion: boolean | undefined) {
  if (reducedMotion === undefined) return
  if (reducedMotion) {
    for (const { duration, draw } of pictures) draw(duration)
    return
  }
  const visible = new Set<Element>()
  let frame = 0
  let time = 0
  let last = 0

  function tick(now: number) {
    time += Math.min(0.06, (now - last) / 1000)
    last = now
    for (const [i, picture] of pictures.entries()) {
      const own = time - i * STAGGER
      const { duration, draw } = picture
      if (own > 0 && visible.has(drawings[i])) draw(Math.min(own % (duration + REST), duration))
    }
    frame = requestAnimationFrame(tick)
  }

  function update() {
    cancelAnimationFrame(frame)
    if (visible.size === 0) return
    last = performance.now()
    frame = requestAnimationFrame(tick)
  }

  const observer = new IntersectionObserver((entries) => {
    for (const { target, isIntersecting } of entries) {
      if (isIntersecting) visible.add(target)
      else visible.delete(target)
    }
    update()
  })
  for (const drawing of drawings) observer.observe(drawing)
  return () => {
    cancelAnimationFrame(frame)
    observer.disconnect()
  }
}
