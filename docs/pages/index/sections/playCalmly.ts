export { playCalmly }

/** How long a video rests, next to how long it plays: a third of the time nothing moves */
const REST = 0.5
/** How much later the video beside it starts, in ms */
const STAGGER = 1200
/** How exactly a video stops where it should, in seconds */
const MARGIN = 0.1

/** Each video plays while it's in view, and rests once in every round. */
function playCalmly(list: HTMLElement) {
  const videos = Array.from(list.querySelectorAll('video'))
  const timers = new Map<HTMLVideoElement, ReturnType<typeof setTimeout>>()
  const wait = (video: HTMLVideoElement, ms: number, then: () => void) => {
    clearTimeout(timers.get(video))
    timers.set(video, setTimeout(then, ms))
  }

  const play = async (video: HTMLVideoElement) => {
    try {
      await video.play()
    } catch {
      return
    }
    video.style.opacity = '1'
    playUntilRest(video)
  }
  const playUntilRest = (video: HTMLVideoElement) => {
    const restAt = Number(video.dataset.restAt)
    // After its rest, it first goes back to its beginning.
    let left = restAt - video.currentTime
    if (left < MARGIN) left += video.duration
    wait(video, 1000 * left, () => {
      // It waited for data
      if (video.currentTime < restAt - MARGIN) return playUntilRest(video)
      video.pause()
      wait(video, 1000 * REST * video.duration, () => void play(video))
    })
  }

  const near = new IntersectionObserver(
    (entries) => {
      for (const { target, isIntersecting } of entries) {
        if (isIntersecting && target instanceof HTMLVideoElement) target.preload = 'auto'
      }
    },
    { rootMargin: '200px 0px' },
  )
  // Those of the hidden theme are never in view.
  const inView = new IntersectionObserver((entries) => {
    for (const { target, isIntersecting } of entries) {
      if (!(target instanceof HTMLVideoElement)) continue
      if (isIntersecting) {
        // Each demo has a video for each theme.
        const column = Math.floor(videos.indexOf(target) / 2) % 2
        wait(target, STAGGER * column, () => void play(target))
        continue
      }
      clearTimeout(timers.get(target))
      target.pause()
    }
  })
  for (const video of videos) {
    near.observe(video)
    inView.observe(video)
  }
  return () => {
    near.disconnect()
    inView.disconnect()
    for (const timer of timers.values()) clearTimeout(timer)
  }
}
