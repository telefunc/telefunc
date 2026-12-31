export { Avatar, drawAvatar }

import { Avatar as Base } from '@base-ui/react/avatar'
import { cn } from 'cn'
import { useEffect, useState } from 'react'
import type { Player } from '../shared'

type Props = { player: Pick<Player, 'id' | 'name' | 'color'>; className?: string; isCutOut?: boolean }

/** The creature of a player on their color, or cut out of it. Its first letter until it's there. */
function Avatar({ player, className, isCutOut = false }: Props) {
  const { id, name, color } = player
  const [src, setSrc] = useState<string>()
  useEffect(() => {
    const show = async () => setSrc(await drawAvatar({ id, color, isCutOut }))
    void show()
  }, [id, color, isCutOut])
  return (
    <Base.Root className={cn('block size-10 shrink-0 overflow-hidden rounded-full', className)} aria-hidden>
      <Base.Image src={src} alt="" className="size-full" />
      <Base.Fallback className="initial" style={{ background: color }}>
        {name.slice(0, 1)}
      </Base.Fallback>
    </Base.Root>
  )
}

type Drawn = { id: string; color: string; isCutOut?: boolean }

/** Made in the browser, the same for everyone. Returns a `data:` URL. */
async function drawAvatar({ id, color, isCutOut }: Drawn): Promise<string> {
  const [{ Avatar, Style }, { default: critters }] = await Promise.all([
    import('@dicebear/core/lite'),
    import('@dicebear/styles/critters.json'),
  ])
  let background = color
  if (isCutOut) background += '00'
  return new Avatar(new Style(critters), { seed: id, backgroundColor: [background] }).toDataUri()
}
