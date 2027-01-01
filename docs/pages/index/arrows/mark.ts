export { getMark }

import { smooth } from '../film/time'
import { SLOPE } from './light'

/** How strong an arrow is in the logo's mark, three arrowheads that get stronger, repeated from left to right */
function getMark(x: number, y: number, width: number, height: number) {
  const period = Math.max(width * 0.95, 760)
  const place = (x + Math.abs(y - height * 0.56) * SLOPE) / period + 0.12
  const u = (place - Math.floor(place)) * 4
  const head = Math.floor(u)
  if (head > 2) return 0
  const part = u - head
  return smooth(0, 0.2, part) * (1 - smooth(0.45, 0.65, part)) * (1 - (2 - head) * 0.34)
}
