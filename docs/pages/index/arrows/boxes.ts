export { getBoxes, getLines, getNear, getRoom, getRow }
export type { Box }

import { smooth } from '../film/time'

type Box = { left: number; top: number; right: number; bottom: number }

/** How close to something the arrows fade away */
const CLOSE = 34

/** The boxes of what `selector` finds, from the top of the page */
function getBoxes(page: Element, selector: string, measure: (element: Element) => Iterable<Box>) {
  const start = page.getBoundingClientRect().top
  return [...page.querySelectorAll(selector)]
    .flatMap((element) => [...measure(element)])
    .map(({ left, top, right, bottom }): Box => ({ left, top: top - start, right, bottom: bottom - start }))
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

/** The boxes that a row of arrows is close to */
function getNear(y: number, boxes: Box[]) {
  return boxes.filter(({ top, bottom }) => y > top - CLOSE && y < bottom + CLOSE)
}

/** From 0 on one of the boxes to 1 away from them */
function getRoom(x: number, y: number, boxes: Box[]) {
  let room = 1
  for (const { left, top, right, bottom } of boxes) {
    const distance = Math.hypot(Math.max(left - x, 0, x - right), Math.max(top - y, 0, y - bottom))
    if (distance < CLOSE) room = Math.min(room, smooth(8, CLOSE, distance))
  }
  return room
}
