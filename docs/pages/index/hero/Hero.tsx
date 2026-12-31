export { Hero }

import React from 'react'
import './hero.css'

function Hero() {
  return (
    <header className="hero">
      <Light />
      <h1>Realtime Functions.</h1>
      <p>Defined on the server, live on every screen.</p>
      <a className="action" href="/start">
        <span>
          Get started
          <svg viewBox="0 0 18 14" aria-hidden="true">
            <path d="m2.5 2 5 5-5 5" />
            <path d="m2.5 2 5 5-5 5" />
            <path d="m2.5 2 5 5-5 5" />
          </svg>
        </span>
      </a>
    </header>
  )
}

/** It rises from behind the film, and the logo's arrows show where it falls */
function Light() {
  return (
    <div className="light" aria-hidden="true">
      <div className="light-side">
        <i />
      </div>
      <div className="light-side">
        <i />
      </div>
    </div>
  )
}
