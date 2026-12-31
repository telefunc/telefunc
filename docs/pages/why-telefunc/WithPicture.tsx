export { WithPicture }

import React, { type ComponentType, type ReactNode, useEffect, useRef, useState } from 'react'
import type { SceneProps } from '../../components/Picture/Parts'
import { createPicture, play } from '../../components/Picture/play'
import './why.css'

type Drawing = { Scene: ComponentType<SceneProps>; duration: number; label: string }

/** A claim, and beside it the picture that shows it */
function WithPicture({ picture, children }: { picture: Drawing; children: ReactNode }) {
  const { Scene, duration, label } = picture
  const drawing = useRef<SVGSVGElement>(null)
  const [player] = useState(() => createPicture(duration))
  useEffect(() => {
    if (drawing.current) return play([drawing.current], [player])
  }, [player])

  return (
    <div className="with-picture">
      <div>{children}</div>
      <svg ref={drawing} className="picture" viewBox="0 0 320 240" role="img" aria-label={label}>
        <Scene move={player.move} />
      </svg>
    </div>
  )
}
