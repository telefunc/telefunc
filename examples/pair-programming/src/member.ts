export { newMember, isFree, identityOf }
export type { Member }

const NAMES = ['Badger', 'Crane', 'Finch', 'Hare', 'Heron', 'Lynx', 'Marten', 'Otter', 'Seal', 'Wren']
// White text is readable on each
const COLORS = ['#2563eb', '#c2410c', '#0f766e', '#9333ea', '#be185d', '#4d7c0f', '#0e7490', '#a16207']

/** What people see of someone in a room, beside their caret too. */
type Member = { name: string; color: string }

/** Someone with a name and a color that nobody else in the room has. They keep `name` if it's free. */
function newMember(others: readonly Member[], name = ''): Member {
  const color = COLORS.find((color) => !others.some((other) => other.color === color)) ?? COLORS[0]
  if (name !== '' && isFree(name, others)) return { name, color }
  const names = NAMES.filter((name) => isFree(name, others))
  return { name: names[Math.floor(Math.random() * names.length)], color }
}

function isFree(name: string, others: readonly Member[]): boolean {
  return !others.some((other) => other.name.toLowerCase() === name.toLowerCase())
}

/** Others see the identity, but not the key: whoever has that can take the place of this page. */
async function identityOf(visitorKey: string): Promise<string> {
  const hash = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(visitorKey))
  return new Uint8Array(hash).toHex()
}
