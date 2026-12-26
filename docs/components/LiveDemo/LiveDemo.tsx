export { LiveDemo }

import React, { useEffect, useState } from 'react'
import './LiveDemo.css'

/** A deployed demo, in a window as wide as the page allows. Its `url` must allow framing, and take a `theme`. */
function LiveDemo({ url, name }: { url: string; name: string }) {
  const src = useThemedUrl(url)
  const [loadedSrc, setLoadedSrc] = useState<string | null>(null)
  const isLoaded = src !== null && src === loadedSrc
  return (
    <figure className="live-demo">
      <div className="live-demo-window">
        <div className="live-demo-bar">
          <span>{name}</span>
          <a href={url} target="_blank" rel="noopener">
            Join from a second tab
          </a>
        </div>
        <div className="live-demo-screen" data-loaded={isLoaded}>
          {src && <iframe src={src} title={name} onLoad={() => setLoadedSrc(src)} />}
          <span className="live-demo-loading" aria-hidden="true">
            Opening the {name.toLowerCase()}…
          </span>
        </div>
      </div>
      <figcaption>Anyone can join, so you may meet other people here.</figcaption>
    </figure>
  )
}

/** The demo's URL with the page's theme, which is only known in the browser */
function useThemedUrl(url: string) {
  const [src, setSrc] = useState<string | null>(null)
  useEffect(() => {
    const root = document.documentElement
    const update = () => {
      const themed = new URL(url)
      themed.searchParams.set('theme', 'light')
      if (root.classList.contains('dark')) themed.searchParams.set('theme', 'dark')
      setSrc(themed.href)
    }
    update()
    const observer = new MutationObserver(update)
    observer.observe(root, { attributeFilter: ['class'] })
    return () => observer.disconnect()
  }, [url])
  return src
}
