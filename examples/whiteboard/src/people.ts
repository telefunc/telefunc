export { GUEST_NAMES }
export type { Person, Presence }

/** Names until people choose their own. Each starts with another letter, which their avatar shows. */
const GUEST_NAMES = [
  'Badger',
  'Camel',
  'Dolphin',
  'Eagle',
  'Fox',
  'Gecko',
  'Heron',
  'Ibex',
  'Jaguar',
  'Koala',
  'Lynx',
  'Moose',
  'Newt',
  'Otter',
  'Puffin',
  'Quail',
  'Raven',
  'Seal',
  'Tiger',
  'Urchin',
  'Vole',
  'Wombat',
  'Yak',
  'Zebra',
]

type Person = { name: string }

/** What everyone sees of a person while they're on the board. */
type Presence = {
  /** Where they point, on the board */
  pointer?: { x: number; y: number; tool: 'pointer' | 'laser' }
  button?: 'up' | 'down'
  selectedElementIds?: Record<string, true>
  /** The part of the board they see: left, top, right, bottom */
  view?: [number, number, number, number]
}
