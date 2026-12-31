export { Page }

import React from 'react'
import { CopyPrompt } from '../../components/CopyPrompt/CopyPrompt'
import { useReducedMotion } from '../../components/Picture/play'
import { Background } from './arrows/Background'
import { Closing } from './closing/Closing'
import { Features } from './features/Features'
import { Film } from './film/Film'
import { Hero } from './hero/Hero'
import { HowItWorks } from './how/HowItWorks'
import { Comparison } from './sections/Comparison'
import { Screencasts } from './sections/Screencasts'
import { Stack } from './sections/Stack'
import './landing.css'

function Page() {
  const reducedMotion = useReducedMotion()
  return (
    <div className="landing">
      <Background>
        <Hero />
        <Film reducedMotion={reducedMotion} />
        <Screencasts />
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
          <Features reducedMotion={reducedMotion} />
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
          <HowItWorks reducedMotion={reducedMotion} />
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
