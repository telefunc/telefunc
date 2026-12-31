export type { Person, Presence }

type Person = { name: string; color: string }

/** What everyone sees of a person while they're on the board. */
type Presence = {
  /** Where they point, on the board */
  pointer?: { x: number; y: number; tool: 'pointer' | 'laser' }
  button?: 'up' | 'down'
  selectedElementIds?: Record<string, true>
  /** The part of the board they see: left, top, right, bottom */
  view?: [number, number, number, number]
}
