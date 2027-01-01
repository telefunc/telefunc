export { Page }

import React from 'react'
import { CopyPrompt } from '../../components/CopyPrompt/CopyPrompt'
import { Background } from './arrows/Background'
import { Closing } from './closing/Closing'
import { Features } from './features/Features'
import { Hero } from './hero/Hero'
import { Comparison } from './sections/Comparison'
import { Stack } from './sections/Stack'
import { UseCases } from './sections/UseCases'
import { Tour } from './tour/Tour'
import './landing.css'

function Page() {
  return (
    <div className="landing">
      <Background>
        <Hero />
        <Tour />
        <section>
          <h2>
            Use cases. <span>Each one is a live app: open it, and share its link.</span>
          </h2>
          <UseCases />
        </section>
        <section>
          <h2>
            How it compares. <span>Telefunc is a library: your server and your database stay yours.</span>
          </h2>
          <Comparison />
          <div className="next">
            <CopyPrompt />
            <a href="/why-telefunc">Why Telefunc?</a>
          </div>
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
        <Closing />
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
      </Background>
    </div>
  )
}
