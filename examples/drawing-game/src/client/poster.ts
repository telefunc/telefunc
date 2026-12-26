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
const DARK = '#17171c'

/** One image with who won and every drawing of the game, on the winner's color. */
async function drawPoster(pictures: Picture[], ranking: Player[]): Promise<Blob> {
  const columns = Math.min(3, Math.max(2, pictures.length))
  const rows = Math.ceil(pictures.length / columns)
  const canvas = document.createElement('canvas')
  canvas.width = MARGIN * 2 + columns * CARD.width + (columns - 1) * GAP
  canvas.height = TOP + rows * (CARD.height + CARD.label + GAP) + 64
  const context = canvas.getContext('2d')
  if (!context) throw new Error('This browser has no 2D canvas.')

  context.fillStyle = ranking[0].color
  context.fillRect(0, 0, canvas.width, canvas.height)
  text(context, whoWon(ranking, ''), { x: MARGIN, y: 128, font: `800 84px ${FONT}` })
  let x = MARGIN
  for (const player of ranking) {
    context.drawImage(await loadImage(await drawAvatar(player)), x, 164, 44, 44)
    x += 54
    x += text(context, `${player.name} ${player.score}`, { x, y: 195, font: `600 26px ${FONT}` }) + 28
  }

  const paper = document.createElement('canvas')
  pictures.forEach(({ word, artist, shapes }, i) => {
    new Ink(paper).draw(shapes)
    const left = MARGIN + (i % columns) * (CARD.width + GAP)
    const top = TOP + Math.floor(i / columns) * (CARD.height + CARD.label + GAP)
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

type TextStyle = { x: number; y: number; font: string; align?: CanvasTextAlign }

/** Returns how wide it is. */
function text(context: CanvasRenderingContext2D, content: string, style: TextStyle): number {
  const { x, y, font, align = 'left' } = style
  context.font = font
  context.fillStyle = DARK
  context.textAlign = align
  context.fillText(content, x, y)
  return context.measureText(content).width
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
