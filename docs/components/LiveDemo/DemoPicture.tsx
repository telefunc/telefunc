export { DemoPicture }

import React from 'react'
import type { Demo } from './demos'

/** A screenshot of the demo in the page's theme. The browser only loads the one that shows. */
function DemoPicture({ demo: { picture } }: { demo: Demo }) {
  return (
    <>
      <img className="demo-picture demo-picture-light" src={picture.light} alt="" loading="lazy" />
      <img className="demo-picture demo-picture-dark" src={picture.dark} alt="" loading="lazy" />
    </>
  )
}
