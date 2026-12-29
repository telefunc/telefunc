import { config } from 'telefunc/client'
import { onGreeter, onHello } from './hello.telefunc'

config.telefuncUrl = '/api/tf'

const greeting = document.querySelector('#greeting')
const unchecked = document.querySelector('#unchecked')
if (!greeting || !unchecked) throw new Error('Missing greeting elements')
greeting.textContent = await onHello('world')

const greet = await onGreeter()
// @ts-expect-error The build turns off the generated argument check.
const first = await onHello(42)
// @ts-expect-error It also turns off the check on the returned function.
const second = await greet(42)
unchecked.textContent = `${first}, ${second}`
