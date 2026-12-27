import { onClock, onLoad } from './Welcome.telefunc'

const clock = await onClock()
clock.listen((time) => show('#clock', new Date(time).toLocaleTimeString()))

show('#welcome', await onLoad('Eva'))

function show(selector: string, text: string) {
  const element = document.querySelector(selector)
  if (element) element.textContent = text
}
