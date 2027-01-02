export { Hero }

import React from 'react'
import './hero.css'

function Hero() {
  return (
    <header className="hero">
      <div className="light" aria-hidden="true" />
      <a className="news" href="/migration">
        Telefunc 0.5 <span>Migrate from 0.4</span>
      </a>
      <h1>Realtime Functions.</h1>
      <p>Defined on the server, live on every screen.</p>
      <a className="action" href="/start" draggable={false}>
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
