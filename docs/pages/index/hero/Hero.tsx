export { Hero }

import React from 'react'
import './hero.css'

function Hero() {
  return (
    <header className="hero">
      <h1>Build realtime apps with simple functions</h1>
      <p>
        Telefunc is an open-source TypeScript library for live data, shared documents and AI answers, in the app you
        already have.
      </p>
      <a className="action" href="/start">
        Get started
      </a>
    </header>
  )
}
