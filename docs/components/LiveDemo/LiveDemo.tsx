export { LiveDemo }

import React from 'react'
import './LiveDemo.css'

/** A deployed demo, open on a computer and a phone: two visitors. Its `url` must allow framing. */
function LiveDemo({ url, name }: { url: string; name: string }) {
  return (
    <figure className="live-demo">
      <div className="live-demo-screens">
        <div className="live-demo-computer">
          <div className="live-demo-bar">
            <span>{name}</span>
            <a href={url} target="_blank" rel="noopener">
              Open in a new tab
            </a>
          </div>
          <iframe src={url} title={`${name}, on a computer`} />
        </div>
        <iframe className="live-demo-phone" src={url} title={`${name}, on a phone`} loading="lazy" />
      </div>
      <figcaption>Anyone can join, so you may meet other people here.</figcaption>
    </figure>
  )
}
