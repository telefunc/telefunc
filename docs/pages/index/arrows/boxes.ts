export { CLOSE, getBoxes, getLines, getRoom }

import { smooth } from '../film/time'
import type { Box } from './picture'

/** How close to a text the arrows fade away */
const CLOSE = 34

/** The boxes in view of what `selector` finds */
function getBoxes(page: Element, selector: string, height: number, measure = getBox) {
  const boxes: Box[] = []
  for (const element of page.querySelectorAll(selector)) {
    const { top, bottom } = element.getBoundingClientRect()
    if (bottom > 0 && top < height) boxes.push(...measure(element))
  }
  return boxes
}

function getBox(element: Element): Iterable<Box> {
  return [element.getBoundingClientRect()]
}

/** Each line of a text, as long as its words */
function getLines(element: Element): Iterable<Box> {
  const lines: Box[] = []
  const range = document.createRange()
  const texts = document.createTreeWalker(element, NodeFilter.SHOW_TEXT)
  while (texts.nextNode()) {
    range.selectNodeContents(texts.currentNode)
    lines.push(...range.getClientRects())
  }
  return lines
}

/** From 0 on a text to 1 away from it */
function getRoom(x: number, y: number, texts: Box[]) {
  let room = 1
  for (const { left, top, right, bottom } of texts) {
    const distance = Math.hypot(Math.max(left - x, 0, x - right), Math.max(top - y, 0, y - bottom))
    if (distance < CLOSE) room = Math.min(room, smooth(8, CLOSE, distance))
  }
  return room
}
