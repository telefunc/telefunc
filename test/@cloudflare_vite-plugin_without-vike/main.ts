import { config } from 'telefunc/client'
import { onGreeter, onHello } from './hello.telefunc'

config.telefuncUrl = '/api/tf'

document.querySelector('#greeting')!.textContent = await onHello('world')

// Not a string: `vite.config.ts` turns the checks off.
const unchecked = 42 as unknown as string
const greet = await onGreeter()
document.querySelector('#unchecked')!.textContent = `${await onHello(unchecked)}, ${await greet(unchecked)}`
