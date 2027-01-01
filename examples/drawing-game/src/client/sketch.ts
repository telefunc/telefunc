export { Sketch }

import { addMark } from '../shared'
import type { Mark, Shape } from '../server/messages'

/** The drawing of the current turn. The canvas follows it. */
class Sketch {
  turn = 0
  fills = 0
  shapes: Shape[] = []
  /** Runs when shapes were added, or when there is a different drawing. */
  onChange = (_change: 'added' | 'replaced') => {}

  add(mark: Mark): void {
    if (mark.turn < this.turn) return
    this.startTurn(mark.turn)
    if (mark.type === 'fill') this.fills++
    addMark(this.shapes, mark)
    if (mark.type === 'undo') this.onChange('replaced')
    else this.onChange('added')
  }

  startTurn(turn: number): void {
    if (turn > this.turn) this.replace(turn, [])
  }

  replace(turn: number, shapes: Shape[]): void {
    this.turn = turn
    this.fills = 0
    this.shapes = shapes
    this.onChange('replaced')
  }
}
