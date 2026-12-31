export { duration, orders, rooms, typing, answer, volume, transfer, signal }
export type { Motion }

import { glide } from '../film/time'

const duration = 3.2
type Motion = (time: number) => { transform?: string; opacity?: number }

function move(x: number, y: number) {
  return `translate(${x}px, ${y}px)`
}

function pulse(time: number, start: number, end: number) {
  return glide((time - start) / 0.3) - glide((time - end) / 0.48)
}

function signal(start: number, end: number, index: number): Motion {
  return (time) => ({ opacity: pulse(time - index * 0.1, start, end) })
}

// Each shot opens on the same frame it leaves behind.
function orderPlaced(time: number) {
  return 1 - glide(time / 0.36) + glide((time - 0.96) / 0.38)
}

function updated(time: number) {
  return 1 - glide(time / 0.42) + glide((time - 1.48) / 0.32)
}

const orders = {
  pointer(time: number) {
    const approach = glide((time - 0.15) / 0.83)
    const press = pulse(time, 0.76, 1)
    return {
      opacity: pulse(time, 0.12, 0.98),
      transform: `${move(41 * (1 - approach), 38 * (1 - approach))} scale(${1 - press * 0.16})`,
    }
  },
  bag: (time: number) => ({ transform: `scale(${1 - 0.1 * pulse(time, 0.78, 1)})` }),
  check: (time: number) => appear(orderPlaced(time)),
  before: (time: number) => ({ opacity: 1 - updated(time) }),
  after: (time: number) => ({ opacity: updated(time) }),
  count: (time: number) => ({ transform: `scale(${1 + 0.13 * pulse(time, 1.5, 1.84)})` }),
  highlight: (time: number) => ({ opacity: pulse(time, 1.48, 1.94) }),
  bar: (time: number) => ({ transform: `scaleY(${0.54 + 0.46 * updated(time - 0.12)})` }),
}

function appear(opacity: number) {
  return { opacity, transform: `scale(${0.72 + 0.28 * opacity})` }
}

function joined(time: number) {
  return 1 - glide(time / 0.36) + glide((time - 0.62) / 0.38)
}

const rooms = {
  mia(time: number) {
    const across = glide((time - 0.77) / 1.15)
    const back = glide((time - 1.96) / 0.82)
    const arc = 4 * across * (1 - across)
    return {
      opacity: joined(time),
      transform: move(
        30 * glide(time / 0.71) - 62 * across + 32 * back,
        12 * glide(time / 0.71) - 24 * arc - 12 * back,
      ),
    }
  },
  ben(time: number) {
    const follow = glide((time - 0.46) / 0.94) - glide((time - 1.78) / 1.1)
    return { transform: move(24 * follow, -15 * follow) }
  },
  leo: (time: number) => ({ opacity: pulse(time, 0, 1.91), transform: move(-24 * glide((time - 1.72) / 0.74), 0) }),
  arrival: (time: number) => appear(joined(time)),
  departure: (time: number) => appear(pulse(time, 0, 1.91)),
}

function typing(text: string, widths: number[], start: number) {
  const letters = Array.from(text, (letter, i) => {
    const at = start + i * 0.23
    function show(time: number) {
      return { opacity: 1 - glide(time / 0.22) + glide((time - at - 0.13) / 0.21) }
    }
    return { letter, at, show }
  })
  function caret(time: number) {
    const erase = glide((time - 0.12) / 0.82)
    let x = 0
    for (const [i, { at }] of letters.entries()) {
      x += widths[i] * (1 - erase + glide((time - at) / 0.38))
    }
    return { transform: move(x, 0) }
  }
  return { letters, caret }
}

const answer = [
  { word: 'Your', x: 0, y: 0 },
  { word: 'order', x: 53, y: 0 },
  { word: 'arrives', x: 114, y: 0 },
  { word: 'on', x: 0, y: 27 },
  { word: 'Friday.', x: 33, y: 27 },
].map(({ word, x, y }, i) => {
  const at = 0.68 + i * 0.36
  function enter(time: number) {
    const opacity = 1 - glide(time / 0.48) + glide((time - at) / 0.4)
    return { opacity, transform: move(0, 8 * (1 - opacity)) }
  }
  return { word, x, y, enter, light: (time: number) => ({ opacity: pulse(time, at, at + 0.3) }) }
})

function volume(send: number, reply: number) {
  function level(time: number) {
    return 0.35 + 0.58 * (glide((time - send) / 0.96) - glide((time - reply) / 0.86))
  }
  return {
    sound: (time: number) => ({ transform: `scaleY(${0.32 + level(time)})` }),
    track: (time: number) => ({ transform: `scaleX(${level(time)})` }),
    knob: (time: number) => ({ transform: move(80 * level(time), 0) }),
  }
}

function progress(time: number) {
  return glide((time - 0.55) / 1.76)
}

const transfer = {
  file(time: number) {
    const sent = progress(time)
    const arc = 4 * sent * (1 - sent)
    return {
      opacity: glide((time - 0.4) / 0.36) - glide((time - 2.3) / 0.28),
      transform: `${move(166 * sent, -36 * arc)} scale(${1 - 0.36 * arc})`,
    }
  },
  target: (time: number) => ({ opacity: pulse(time, 0.05, 1.88) }),
  copy: (time: number) => ({ opacity: 1 - glide(time / 0.4) + glide((time - 2.1) / 0.2) }),
  track: (time: number) => ({ opacity: pulse(time, 0.2, 2.32) }),
  progress: (time: number) => ({ transform: `scaleX(${progress(time)})` }),
  check: (time: number) => appear(1 - glide(time / 0.36) + glide((time - 2.24) / 0.42)),
}
