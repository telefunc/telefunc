export { newMember, isFree, identityOf }
export type { Member }

import { guests, colors } from './guests'

/** What people see of someone in a room, beside their caret too. */
type Member = { name: string; color: string }

/** Someone with a name and a color that nobody else in the room has. They keep `name` if it's free. */
function newMember(others: readonly Member[], name = ''): Member {
  const color = colors.find((color) => !others.some((other) => other.color === color)) ?? colors[0]
  if (name !== '' && isFree(name, others)) return { name, color }
  return { name: guests.find((candidate) => isFree(candidate, others)) ?? 'Guest', color }
}

function isFree(name: string, others: readonly Member[]): boolean {
  return !others.some((other) => other.name.toLowerCase() === name.toLowerCase())
}

/** Others see the identity, but not the key: whoever has that can take the place of this page. */
async function identityOf(visitorKey: string): Promise<string> {
  const hash = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(visitorKey))
  return new Uint8Array(hash).toHex()
}
