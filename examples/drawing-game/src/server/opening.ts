export { openingWord, openingDrawing }

import type { Shape } from './messages'

function openingWord() {
  const words = ['sun', 'flower', 'rainbow']
  return words[Math.floor(Math.random() * words.length)]
}

/** A colorful first turn, made with the same pens and paint bucket as everyone uses. */
function openingDrawing(word: string) {
  const drawing: Shape[] = []
  const black = 0
  const orange = 5
  const yellow = 6
  const green = 7
  const pink = 11

  function pen(color: number, size: number, points: number[]) {
    const id = drawing.length
    for (let i = 0; i < points.length; i += 24) {
      drawing.push({ type: 'line', id, color, size, points: points.slice(i, i + 24).map(Math.round) })
    }
  }

  function disc(x: number, y: number, radius: number) {
    pen(orange, 2, arc(x, y, radius))
    drawing.push({ type: 'fill', x, y, color: yellow })
  }

  function smile(y: number) {
    for (const x of [354, 446]) pen(black, 2, [x, y - 10, x, y + 4])
    pen(black, 1, [374, y + 22, 385, y + 36, 402, y + 39, 417, y + 34, 425, y + 21])
    for (const x of [330, 470]) pen(pink, 2, [x - 6, y + 18, x + 7, y + 18])
  }

  if (word === 'sun') {
    disc(400, 300, 149)
    for (let i = 0; i < 14; i++) {
      const angle = (i * Math.PI) / 7
      const ray = (r: number) => [400 + r * Math.cos(angle), 300 + r * Math.sin(angle)]
      pen(orange, 2, [...ray(188), ...ray(239 + (i % 2) * 24)])
    }
    smile(282)
  }
  if (word === 'flower') {
    pen(green, 2, [408, 412, 417, 481, 401, 540])
    pen(green, 3, [410, 490, 357, 446, 293, 431, 345, 473, 409, 489])
    pen(green, 3, [413, 472, 466, 417, 518, 409, 477, 450, 414, 472])
    for (let i = 0; i < 8; i++) {
      const a = (i * Math.PI) / 4
      const x = Math.round(400 + 140 * Math.cos(a))
      const y = Math.round(222 + 140 * Math.sin(a))
      pen(pink, 2, arc(x, y, 48))
      drawing.push({ type: 'fill', x, y, color: pink })
    }
    disc(400, 222, 85)
    smile(210)
  }
  if (word === 'rainbow') {
    const bands = [4, orange, yellow, green, 8, 10]
    bands.forEach((color, i) => pen(color, 3, arc(400, 358, 306 - 25 * i, Math.PI)))
    for (const x of [153, 647]) {
      pen(2, 3, [x - 76, 378, x + 76, 378])
      pen(2, 3, [x - 43, 351, x + 43, 351])
      pen(8, 2, [
        x - 60,
        447,
        x - 100,
        431,
        x - 101,
        395,
        x - 74,
        370,
        x - 48,
        370,
        x - 35,
        329,
        x + 4,
        315,
        x + 44,
        340,
        x + 54,
        366,
        x + 83,
        374,
        x + 103,
        402,
        x + 96,
        437,
        x + 58,
        449,
        x - 68,
        447,
      ])
      for (const dx of [-26, 26]) pen(black, 1, [x + dx, 392, x + dx, 400])
      pen(black, 1, [x - 12, 407, x, 420, x + 12, 407])
    }
  }
  return drawing
}

function arc(x: number, y: number, radius: number, sweep = 2 * Math.PI) {
  const points: number[] = []
  const count = Math.ceil((radius * sweep) / 14)
  for (let i = 0; i <= count; i++) {
    const angle = (sweep * i) / count
    points.push(x - radius * Math.cos(angle), y - radius * Math.sin(angle))
  }
  return points
}
