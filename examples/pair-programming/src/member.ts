export { newMember, isFree, authorOf }
export type { Member }

const NAMES = ['Badger', 'Crane', 'Finch', 'Hare', 'Heron', 'Lynx', 'Marten', 'Otter', 'Seal', 'Wren']
// White text is readable on each
const COLORS = ['#2563eb', '#c2410c', '#0f766e', '#9333ea', '#be185d', '#4d7c0f', '#0e7490', '#a16207']

/** What people see of someone in a room. `author`: the Yjs client id they write as. */
type Member = { name: string; color: string; author: number }

/** Someone with a name and a color that nobody else in the room has. They keep `name` if it's free. */
function newMember(author: number, others: readonly Member[], name = ''): Member {
  const color = COLORS.find((color) => !others.some((other) => other.color === color)) ?? COLORS[0]
  if (name !== '' && isFree(name, others)) return { name, color, author }
  const names = NAMES.filter((name) => isFree(name, others))
  return { name: names[Math.floor(Math.random() * names.length)], color, author }
}

function isFree(name: string, others: readonly Member[]): boolean {
  return !others.some((other) => other.name.toLowerCase() === name.toLowerCase())
}

/** The Yjs client id that only the page with this key can show a caret as. Others see the id, not the key. */
async function authorOf(key: string): Promise<number> {
  const hash = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(key))
  // As many bits as a number holds
  return Number(new DataView(hash).getBigUint64(0) >> 11n)
}
