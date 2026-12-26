export { swap }

import { flushSync } from 'react-dom'

const DURATION = 560
const easing = 'cubic-bezier(0.32, 0.72, 0, 1)'
const reducedMotion = '(prefers-reduced-motion: reduce)'

type Box = { left: number; top: number; width: number; height: number }
/** What a window showed before the change */
type Before = { copy: HTMLElement; box: Box }

/** Replaces the demo in both windows. A card grows into its document, and everything else fades. */
function swap(stage: Element, change: () => void) {
  if (matchMedia(reducedMotion).matches) return change()
  // A swap that still runs ends here
  for (const layer of stage.querySelectorAll('.window-layer')) layer.remove()
  const before = getWindows(stage).map(copyBody)
  flushSync(change)
  getWindows(stage).forEach((element, i) => animate(element, before[i]))
}

function getWindows(stage: Element) {
  return [...stage.querySelectorAll<HTMLElement>('.window')]
}

function copyBody(element: HTMLElement): Before {
  const body = getBody(element)
  const copy = body.cloneNode(true) as HTMLElement
  const box = getBox(body, element)
  Object.assign(copy.style, { left: `${box.left}px`, top: `${box.top}px` })
  Object.assign(copy.style, { width: `${box.width}px`, height: `${box.height}px` })
  copy.classList.add('window-layer')
  copy.inert = true
  return { copy, box }
}

async function animate(element: HTMLElement, { copy }: Before) {
  const body = getBody(element)
  element.append(copy)
  const opensDocument = body.matches('.document') && copy.matches('.board')
  const closesDocument = body.matches('.board') && copy.matches('.document')
  if (opensDocument) await zoom(element, copy, body, false)
  else if (closesDocument) await zoom(element, body, copy, true)
  else await fade(copy, body)
  copy.remove()
}

async function fade(before: Element, after: Element) {
  const leaving = before.animate({ opacity: [1, 0] }, { duration: 140, fill: 'both' })
  after.animate({ opacity: [0, 1] }, { duration: 260, delay: 90, fill: 'backwards', easing: 'ease-out' })
  await finish(leaving)
}

/** One surface goes from the card to the whole window, or back. The document's title moves on it. */
async function zoom(element: HTMLElement, board: HTMLElement, sheet: HTMLElement, isBack: boolean) {
  const card = board.querySelector<HTMLElement>('.card[data-opened="true"]')
  const parts = getParts(card, sheet)
  if (!card || !parts) return
  const from = getBox(card, element)
  const to = getSheetBox(element, sheet)
  const play = (target: Element, frames: Keyframe[], options: KeyframeAnimationOptions = {}) => {
    if (isBack) frames.reverse()
    return target.animate(frames, { duration: DURATION, easing, fill: 'both', ...options })
  }

  const surface = document.createElement('div')
  surface.className = 'window-layer window-surface'
  element.append(surface)
  const { background: cardColor, boxShadow, borderRadius } = getComputedStyle(card)
  const { backgroundColor: windowColor } = getComputedStyle(element)
  const growing = play(surface, [
    { ...toPixels(from), background: cardColor, boxShadow, borderRadius },
    { ...toPixels(to), background: windowColor, boxShadow: 'none', borderRadius: '0 0 14px 14px' },
  ])

  sheet.classList.add('window-sheet')
  const animations = [growing, play(sheet, [{ clipPath: getClip(from, sheet, element) }, { clipPath: 'inset(0)' }])]
  for (const [small, big] of parts)
    animations.push(play(big, [{ transform: getMove(small, big) }, { transform: 'none' }]))
  const text = sheet.querySelector('.document-text')
  if (text) {
    // The text comes along with the title
    const distance = getTextBox(parts[0][0]).top - getTextBox(parts[0][1]).top
    animations.push(play(text, [{ transform: `translateY(${distance}px)` }, { transform: 'none' }]))
    let timing = { duration: 260, delay: 130 }
    if (isBack) timing = { duration: 110, delay: 0 }
    animations.push(play(text, [{ opacity: 0 }, { opacity: 1 }], { ...timing, easing: 'ease-out' }))
  }
  animations.push(play(board, [{ opacity: 1 }, { opacity: 0 }], { duration: DURATION * 0.7 }))
  card.style.visibility = 'hidden'

  await finish(growing)
  card.style.visibility = ''
  sheet.classList.remove('window-sheet')
  surface.remove()
  for (const animation of animations) animation.cancel()
}

/** The texts that the card and the document share */
function getParts(card: HTMLElement | null, sheet: HTMLElement) {
  const texts = [card?.querySelector('.card-title'), sheet.querySelector('strong')]
  const tags = [card?.querySelector('.card-tag'), sheet.querySelector('.card-tag')]
  const parts = [texts, tags]
  if (parts.flat().some((part) => !part)) return null
  return parts as [HTMLElement, HTMLElement][]
}

function getMove(small: HTMLElement, big: HTMLElement) {
  const from = getTextBox(small)
  const to = getTextBox(big)
  const scale = parseFloat(getComputedStyle(small).fontSize) / parseFloat(getComputedStyle(big).fontSize)
  const own = big.getBoundingClientRect()
  // The part scales around its own corner, not the corner of its text
  const x = from.left - own.left - (to.left - own.left) * scale
  const y = from.top - own.top - (to.top - own.top) * scale
  return `translate(${x}px, ${y}px) scale(${scale})`
}

function getTextBox(element: HTMLElement) {
  const range = document.createRange()
  range.selectNodeContents(element)
  return range.getBoundingClientRect()
}

function getClip(card: Box, sheet: HTMLElement, element: HTMLElement) {
  const box = getBox(sheet, element)
  const right = box.left + box.width - card.left - card.width
  const bottom = box.top + box.height - card.top - card.height
  return `inset(${card.top - box.top}px ${right}px ${bottom}px ${card.left - box.left}px)`
}

function getSheetBox(element: HTMLElement, sheet: HTMLElement): Box {
  const { top } = getBox(sheet, element)
  return { left: 0, top, width: element.clientWidth, height: element.clientHeight - top }
}

function getBody(element: HTMLElement) {
  const body = element.querySelector<HTMLElement>('.window-body')
  if (!body) throw new Error('A window has a body')
  return body
}

function getBox(element: Element, parent: Element): Box {
  const { left, top, width, height } = element.getBoundingClientRect()
  const origin = parent.getBoundingClientRect()
  return { left: left - origin.left, top: top - origin.top, width, height }
}

function toPixels({ left, top, width, height }: Box) {
  return { left: `${left}px`, top: `${top}px`, width: `${width}px`, height: `${height}px` }
}

/** Also ends when the animation is cancelled, because the page is left */
async function finish(animation: Animation) {
  await animation.finished.catch(() => {})
}
