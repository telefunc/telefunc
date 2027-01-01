export { Page }

import React from 'react'
import { CopyPrompt } from '../../components/CopyPrompt/CopyPrompt'
import { Background } from '../index/arrows/Background'
import { Closing } from '../index/closing/Closing'
import { Features } from '../index/features/Features'
import { Hero } from '../index/hero/Hero'
import { HowItWorks } from '../index/how/HowItWorks'
import { Comparison } from '../index/sections/Comparison'
import { Footer } from '../index/sections/Footer'
import { Stack } from '../index/sections/Stack'
import { UseCases } from './UseCases'
import '../index/landing.css'
import './v2.css'

function Page() {
  return (
    <div className="landing">
      <Background>
        <Hero />
        <HowItWorks seconds={9} />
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
        <Footer />
      </Background>
      {/* DocPress looks for one on every page except `/` */}
      <span className="doc-page" hidden />
    </div>
  )
}
