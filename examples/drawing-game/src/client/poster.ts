export { drawPoster, sharePoster }

import type { Picture, Player } from '../shared'
import { drawAvatar } from './Avatar'
import { Ink } from './ink'
import { whoWon } from './wording'

const MARGIN = 56
const GAP = 24
const CARD = { width: 352, height: 264, label: 52 }
const TOP = 236
const FONT = "'Gabarito Variable', sans-serif"
const SCORE = { font: `600 26px ${FONT}`, avatar: 44, height: 56 }
const DARK = '#17171c'

/** One image with who won and every drawing of the game, on the winner's color. */
async function drawPoster(pictures: Picture[], ranking: Player[]): Promise<Blob> {
  const columns = Math.min(3, Math.max(2, pictures.length))
  const rows = Math.ceil(pictures.length / columns)
  const canvas = document.createElement('canvas')
  const context = canvas.getContext('2d')
  if (!context) throw new Error('This browser has no 2D canvas.')
  canvas.width = MARGIN * 2 + columns * CARD.width + (columns - 1) * GAP
  const scores = placeScores(context, ranking)
  const cardsTop = TOP + scores[scores.length - 1].row * SCORE.height
  // A new size clears the canvas and its styles
  canvas.height = cardsTop + rows * (CARD.height + CARD.label + GAP) + 64

  context.fillStyle = `color-mix(in srgb, ${ranking[0].color} 34%, white)`
  context.fillRect(0, 0, canvas.width, canvas.height)
  text(context, whoWon(ranking, ''), { x: MARGIN, y: 128, font: `800 84px ${FONT}` })
  for (const { player, label, x, row } of scores) {
    const y = 164 + row * SCORE.height
    context.drawImage(await loadImage(await drawAvatar(player)), x, y, SCORE.avatar, SCORE.avatar)
    text(context, label, { x: x + SCORE.avatar + 10, y: y + 31, font: SCORE.font })
  }

  const paper = document.createElement('canvas')
  pictures.forEach(({ word, artist, shapes }, i) => {
    new Ink(paper).draw(shapes)
    const left = MARGIN + (i % columns) * (CARD.width + GAP)
    const top = cardsTop + Math.floor(i / columns) * (CARD.height + CARD.label + GAP)
    context.fillStyle = 'white'
    context.beginPath()
    context.roundRect(left, top, CARD.width, CARD.height + CARD.label, 16)
    context.fill()
    context.drawImage(paper, left + 8, top + 8, CARD.width - 16, CARD.height - 12)
    const y = top + CARD.height + 32
    text(context, word, { x: left + 18, y, font: `700 26px ${FONT}` })
    text(context, artist, { x: left + CARD.width - 18, y, font: `500 20px ${FONT}`, align: 'right' })
  })
  let footer = location.host
  if (pictures.some(({ artist }) => artist === 'Computer')) {
    footer += '   The computer’s doodles: Google’s Quick, Draw!, CC BY 4.0'
  }
  text(context, footer, { x: MARGIN, y: canvas.height - 32, font: `500 18px ${FONT}` })

  return await new Promise((resolve, reject) => {
    canvas.toBlob((blob) => {
      if (blob) resolve(blob)
      else reject(new Error('The image could not be made.'))
    }, 'image/png')
  })
}

/** As many scores in a row as fit. */
function placeScores(context: CanvasRenderingContext2D, ranking: Player[]) {
  context.font = SCORE.font
  let x = MARGIN
  let row = 0
  return ranking.map((player) => {
    const label = `${player.name} ${player.score}`
    const width = SCORE.avatar + 10 + context.measureText(label).width
    if (x > MARGIN && x + width > context.canvas.width - MARGIN) {
      x = MARGIN
      row++
    }
    const place = { player, label, x, row }
    x += width + 28
    return place
  })
}

type TextStyle = { x: number; y: number; font: string; align?: CanvasTextAlign }

function text(context: CanvasRenderingContext2D, content: string, style: TextStyle): void {
  const { x, y, font, align = 'left' } = style
  context.font = font
  context.fillStyle = DARK
  context.textAlign = align
  context.fillText(content, x, y)
}

async function loadImage(src: string): Promise<HTMLImageElement> {
  const image = new Image(100, 100)
  image.src = src
  await image.decode()
  return image
}

/** Opens the share sheet of a phone, and saves the image elsewhere. */
async function sharePoster(image: Blob): Promise<'shared' | 'saved'> {
  const file = new File([image], 'our-drawings.png', { type: 'image/png' })
  const isPhone = matchMedia('(pointer: coarse)').matches
  if (isPhone && navigator.canShare?.({ files: [file] })) {
    // Closing the sheet rejects, and isn't a failure.
    await navigator.share({ files: [file] }).catch(() => {})
    return 'shared'
  }
  const link = document.createElement('a')
  link.href = URL.createObjectURL(file)
  link.download = file.name
  link.click()
  setTimeout(() => URL.revokeObjectURL(link.href), 10_000)
  return 'saved'
}
