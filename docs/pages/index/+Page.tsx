export { Page }

import React from 'react'
import { Film } from './film/Film'
import { HowItWorks } from './how/HowItWorks'
import { Comparison } from './sections/Comparison'
import { Features } from './sections/Features'
import { Screencasts } from './sections/Screencasts'
import { Stack } from './sections/Stack'
import './landing.css'

function Page() {
  return (
    <div className="landing">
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
      <Film />
      <Screencasts />
      <section>
        <h2>How it compares</h2>
        <Comparison />
        <a className="more" href="/why-telefunc">
          Why Telefunc?
        </a>
      </section>
      <section>
        <h2>
          Everything realtime. <span>Use what your app needs.</span>
        </h2>
        <Features />
      </section>
      <section>
        <h2>
          Works with your stack. <span>Keep your framework, your database and your hosting.</span>
        </h2>
        <Stack />
      </section>
      <section>
        <h2>
          It’s just a function. <span>Write it on your server, import it in the browser, and call it.</span>
        </h2>
        <HowItWorks />
      </section>
      <p className="llms-txt">
        For AI agents: <a href="/llms.txt">llms.txt</a> lists all pages of these docs.
      </p>
      <footer>
        <span>Open source, MIT license</span>
        <nav aria-label="Project">
          <a href="/start">Docs</a>
          <a href="https://github.com/telefunc/telefunc">GitHub</a>
          <a href="https://discord.gg/VJKjMNMguV">Discord</a>
          <a href="https://github.com/telefunc/telefunc/blob/main/CHANGELOG.md">Changelog</a>
        </nav>
      </footer>
    </div>
  )
}
