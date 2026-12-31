export { createPicture, play }
export type { Picture }

import { type Motion, duration } from './story'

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

function play(list: HTMLUListElement, pictures: Picture[]) {
  const links = Array.from(list.querySelectorAll('a'))
  const visible = new Set<Element>()
  const reduced = matchMedia('(prefers-reduced-motion: reduce)')
  let current = -1
  let frame = 0
  let time = 0
  let last = 0

  function stop() {
    cancelAnimationFrame(frame)
    if (current < 0) return
    links[current].removeAttribute('data-playing')
    pictures[current].draw(duration)
    current = -1
  }

  function start(index: number) {
    stop()
    if (index < 0 || reduced.matches || document.hidden) return
    current = index
    frame = requestAnimationFrame(begin)
  }

  function begin(now: number) {
    // When the pointer comes straight back, let the interrupted picture settle first.
    const picture = links[current].querySelector('svg')
    if (picture?.getAnimations({ subtree: true }).length) {
      frame = requestAnimationFrame(begin)
      return
    }
    time = 0
    last = now
    links[current].setAttribute('data-playing', '')
    frame = requestAnimationFrame(tick)
  }

  function tick(now: number) {
    time += Math.min(0.06, (now - last) / 1000)
    last = now
    if (time >= duration) return next()
    pictures[current].draw(time)
    frame = requestAnimationFrame(tick)
  }

  function next() {
    const after = links.findIndex((link, i) => i > current && visible.has(link))
    if (after >= 0) return start(after)
    start(links.findIndex((link) => visible.has(link)))
  }

  function update() {
    if (document.hidden || reduced.matches) return stop()
    if (visible.has(links[current]) === false) next()
  }

  const observer = new IntersectionObserver(
    (entries) => {
      for (const entry of entries) {
        if (entry.intersectionRatio >= 0.35) visible.add(entry.target)
        else visible.delete(entry.target)
      }
      update()
    },
    { threshold: [0, 0.35] },
  )

  const events = new AbortController()
  const options = { signal: events.signal }
  for (const [i, link] of links.entries()) {
    observer.observe(link)
    const hover = (event: PointerEvent) => {
      if (event.pointerType === 'mouse') start(i)
    }
    const focus = () => {
      if (link.matches(':focus-visible')) start(i)
    }
    link.addEventListener('pointerenter', hover, options)
    link.addEventListener('focus', focus, options)
  }
  reduced.addEventListener('change', update, options)
  document.addEventListener('visibilitychange', update, options)
  return () => {
    stop()
    observer.disconnect()
    events.abort()
  }
}
