export { getBoxes, getLines, getRoom, getRow }
export type { Box }

import { smooth } from '../film/time'

type Box = { left: number; top: number; right: number; bottom: number }

/** How close to something the arrows fade away */
const CLOSE = 34

/** The boxes in view of what `selector` finds */
function getBoxes(page: Element, selector: string, height: number, measure: (element: Element) => Iterable<Box>) {
  const boxes: Box[] = []
  for (const element of page.querySelectorAll(selector)) {
    const { top, bottom } = element.getBoundingClientRect()
    if (bottom > 0 && top < height) boxes.push(...measure(element))
  }
  return boxes
}

/** From one side of the page to the other, as high as the element */
function getRow(element: Element): Iterable<Box> {
  const { top, bottom } = element.getBoundingClientRect()
  return [{ left: -Infinity, top, right: Infinity, bottom }]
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

/** From 0 on one of the boxes to 1 away from them */
function getRoom(x: number, y: number, boxes: Box[]) {
  let room = 1
  for (const { left, top, right, bottom } of boxes) {
    if (y < top - CLOSE || y > bottom + CLOSE) continue
    const distance = Math.hypot(Math.max(left - x, 0, x - right), Math.max(top - y, 0, y - bottom))
    if (distance < CLOSE) room = Math.min(room, smooth(8, CLOSE, distance))
  }
  return room
}
