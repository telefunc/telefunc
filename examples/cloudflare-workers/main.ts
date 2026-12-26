import { onClock, onLoad } from './Welcome.telefunc'

show('#welcome', await onLoad('Eva'))

const clock = await onClock()
clock.listen((time) => show('#clock', new Date(time).toLocaleTimeString()))

function show(selector: string, text: string) {
  const element = document.querySelector(selector)
  if (element) element.textContent = text
}
