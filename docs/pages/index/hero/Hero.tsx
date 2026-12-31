export { Hero }

import React from 'react'
import './hero.css'

function Hero() {
  return (
    <header className="hero">
      <Light />
      <h1>
        <span>Build realtime apps </span>
        <span>with simple functions</span>
      </h1>
      <p>
        Telefunc is an open-source TypeScript library for live data, shared documents and AI answers, in the app you
        already have.
      </p>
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
