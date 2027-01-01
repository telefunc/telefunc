export { playMostVisible }

/** With less of a picture in view than this, nobody is watching it */
const WATCHED = 0.3
const STEPS = Array.from({ length: 51 }, (_, i) => i / 50)

/** Plays the video that is most in view, from its beginning. The others rest. */
function playMostVisible(container: HTMLElement) {
  const visible = new Map<HTMLVideoElement, number>()
  let playing: HTMLVideoElement | null = null

  const near = new IntersectionObserver(
    (entries) => {
      for (const { target, isIntersecting } of entries) {
        if (isIntersecting && target instanceof HTMLVideoElement) target.preload = 'auto'
      }
    },
    { rootMargin: '50% 0px' },
  )
  const inView = new IntersectionObserver(
    (entries) => {
      for (const { target, intersectionRatio } of entries) {
        if (target instanceof HTMLVideoElement) visible.set(target, intersectionRatio)
      }
      const next = getMostVisible(visible)
      if (next === playing) return
      if (playing) rest(playing)
      if (next) void start(next)
      playing = next
    },
    { threshold: STEPS },
  )
  for (const video of container.querySelectorAll('video')) {
    near.observe(video)
    inView.observe(video)
  }
  return () => {
    near.disconnect()
    inView.disconnect()
    if (playing) rest(playing)
  }
}

function getMostVisible(visible: Map<HTMLVideoElement, number>) {
  let most: HTMLVideoElement | null = null
  let mostRatio = WATCHED
  for (const [video, ratio] of visible) {
    if (ratio <= mostRatio) continue
    most = video
    mostRatio = ratio
  }
  return most
}

async function start(video: HTMLVideoElement) {
  video.currentTime = 0
  try {
    await video.play()
  } catch {
    return
  }
  video.style.opacity = '1'
}

/** Fades to the image below it, the video's first frame */
function rest(video: HTMLVideoElement) {
  video.pause()
  video.style.opacity = '0'
}
