export { LiveDemo }

import React from 'react'
import './LiveDemo.css'

/** A deployed demo, opened twice: two visitors in one tab. Its `url` must allow framing. */
function LiveDemo({ url, name }: { url: string; name: string }) {
  return (
    <figure className="live-demo">
      <div className="live-demo-screens">
        <iframe src={url} title={`${name}, first visitor`} loading="lazy" />
        <iframe src={url} title={`${name}, second visitor`} loading="lazy" />
      </div>
      <figcaption>
        <span>Anyone can join, so you may meet other people here.</span>
        <a href={url} target="_blank" rel="noopener">
          Open it in a new tab
        </a>
      </figcaption>
    </figure>
  )
}
