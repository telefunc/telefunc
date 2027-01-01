export { WithPicture, WidePicture }

import React, { type ComponentType, type ReactNode, useEffect, useRef, useState } from 'react'
import type { SceneProps } from '../../components/Picture/Parts'
import { createPicture, play, useReducedMotion } from '../../components/Picture/play'
import './why.css'

type Drawing = { Scene: ComponentType<SceneProps>; duration: number; label: string; viewBox?: string }

/** A claim, and beside it the picture that shows it */
function WithPicture({ picture, children }: { picture: Drawing; children: ReactNode }) {
  return (
    <div className="with-picture">
      <div>{children}</div>
      <Played drawing={picture} />
    </div>
  )
}

/** As wide as the text. On a phone, its second part stands below the first one. */
function WidePicture({ picture }: { picture: { beside: Drawing; below: Drawing } }) {
  return (
    <div className="wide-picture">
      <Played drawing={picture.beside} />
      <Played drawing={picture.below} />
    </div>
  )
}

function Played({ drawing }: { drawing: Drawing }) {
  const { Scene, duration, label, viewBox = '0 0 320 240' } = drawing
  const reducedMotion = useReducedMotion()
  const svg = useRef<SVGSVGElement>(null)
  const [player] = useState(() => createPicture(duration))
  useEffect(() => {
    if (svg.current) return play([svg.current], [player], reducedMotion)
  }, [player, reducedMotion])

  return (
    <svg ref={svg} className="picture" viewBox={viewBox} role="img" aria-label={label}>
      <Scene move={player.move} />
    </svg>
  )
}
