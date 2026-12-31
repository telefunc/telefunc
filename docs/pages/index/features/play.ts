export { createPicture, play }
export type { Picture }

import { type Motion, duration } from './story'

/** How much later the next picture starts, in seconds */
const STAGGER = 0.45
/** How long a picture rests before it starts again */
const REST = 0.8

type Picture = ReturnType<typeof createPicture>

function createPicture() {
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
  return { move, draw }
}

/** All pictures in view play in a loop, each a moment after the one before it. */
function play(list: HTMLUListElement, pictures: Picture[]) {
  const links = Array.from(list.querySelectorAll('a'))
  const visible = new Set<Element>()
  const reduced = matchMedia('(prefers-reduced-motion: reduce)')
  let frame = 0
  let time = 0
  let last = 0

  function tick(now: number) {
    time += Math.min(0.06, (now - last) / 1000)
    last = now
    for (const [i, picture] of pictures.entries()) {
      const own = time - i * STAGGER
      if (own > 0 && visible.has(links[i])) picture.draw(Math.min(own % (duration + REST), duration))
    }
    frame = requestAnimationFrame(tick)
  }

  function update() {
    cancelAnimationFrame(frame)
    if (reduced.matches) {
      for (const picture of pictures) picture.draw(duration)
      return
    }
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
  for (const link of links) observer.observe(link)
  reduced.addEventListener('change', update)
  return () => {
    cancelAnimationFrame(frame)
    observer.disconnect()
    reduced.removeEventListener('change', update)
  }
}
