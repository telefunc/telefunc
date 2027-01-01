export { glow, brighten, enter }

import { glide, spring } from '../../index/film/time'

/** Light from `start` to `end`, with a soft beginning and end */
function glow(time: number, start: number, end: number) {
  return glide((time - start) / 0.18) - glide((time - end) / 0.42)
}

/** From white to the brand's yellow */
function brighten(light: number) {
  return { fill: `color-mix(in srgb, var(--brand) ${Math.round(100 * light)}%, #f5f5f3)` }
}

function enter(time: number) {
  const opacity = spring(time, 15)
  return { opacity, transform: `translateY(${8 * (1 - opacity)}px)` }
}
