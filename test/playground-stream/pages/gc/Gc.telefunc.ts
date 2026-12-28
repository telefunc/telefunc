export {
  onGcStreamArg,
  onGcFileArg,
  onGcBlobArg,
  onGcFunctionArg,
  onGcSubjectArg,
  onGcObservableArg,
  onGcIgnoredStreamArg,
  onGcIgnoredFileArg,
  onGcIgnoredBlobArg,
  onGcGenerator,
  onGcStream,
  onGcChannel,
  onGcBroadcast,
  onGcFunction,
  onGcFileDownload,
  onGcBlobDownload,
  onGcPendingPromise,
  onGcPromise,
  onGcFile,
  onGcBlob,
  onGcSubject,
  onGcObservable,
  onGcSignalStreamArg,
  onGcSignalStreamArgBlob,
  onGcListened,
}

import { BroadcastChannel, Channel, download, getContext } from 'telefunc'
import { Observable, Subject, filter, firstValueFrom, interval } from 'rxjs'
import { cleanupState } from '../../cleanup-state'
import { sleep } from '../../sleep'

// Each telefunction records under `gc_<case>_<event>` what the e2e test waits for, the case being the page's button.

function fired(name: string, event: string) {
  cleanupState[`gc_${name}_${event}`] = 'fired'
}

function recordContextClose(name: string) {
  getContext().onClose(() => fired(name, 'contextOnClose'))
}

/** A stream that sends one chunk and then waits, which records its cancel. */
function openStream(name: string) {
  return new ReadableStream<Uint8Array<ArrayBuffer>>({
    start(controller) {
      controller.enqueue(new TextEncoder().encode('chunk'))
    },
    cancel() {
      fired(name, 'cancel')
    },
  })
}

// ── Arguments ──

async function onGcStreamArg(stream: ReadableStream<Uint8Array>) {
  recordContextClose('stream-arg')
  return (await new Response(stream).arrayBuffer()).byteLength
}

async function onGcFileArg(file: File) {
  recordContextClose('file-arg')
  return (await file.text()).length
}

async function onGcBlobArg(blob: Blob) {
  recordContextClose('blob-arg')
  return (await blob.text()).length
}

async function onGcFunctionArg(fn: () => Promise<void>) {
  recordContextClose('function-arg')
  await fn()
}

async function onGcSubjectArg(subject: Subject<string>) {
  recordContextClose('subject-arg')
  return firstValueFrom(subject)
}

async function onGcObservableArg(observable: Observable<string>) {
  recordContextClose('observable-arg')
  return firstValueFrom(observable)
}

async function onGcSignalStreamArg(stream: ReadableStream<Uint8Array>) {
  recordContextClose('signal-stream-arg')
  return (await new Response(stream).arrayBuffer()).byteLength
}

async function onGcSignalStreamArgBlob(stream: ReadableStream<Uint8Array>) {
  recordContextClose('signal-stream-arg-blob')
  return new Response(stream).blob()
}

// Each takes a value and never reads it.

async function onGcIgnoredStreamArg(_stream: ReadableStream<Uint8Array>) {
  recordContextClose('ignored-stream-arg')
}

async function onGcIgnoredFileArg(_file: File) {
  recordContextClose('ignored-file-arg')
}

async function onGcIgnoredBlobArg(_blob: Blob) {
  recordContextClose('ignored-blob-arg')
}

// ── Return values ──

async function onGcGenerator() {
  recordContextClose('generator')
  return (async function* () {
    try {
      // A generator waiting on `await` would end only at its next `yield`.
      while (true) {
        yield 'next'
        await sleep(100)
      }
    } finally {
      fired('generator', 'finally')
    }
  })()
}

async function onGcStream() {
  recordContextClose('stream')
  return openStream('stream')
}

async function onGcChannel() {
  recordContextClose('channel')
  const channel = new Channel<string, string>()
  channel.onClose(() => fired('channel', 'onClose'))
  return channel
}

async function onGcBroadcast() {
  recordContextClose('broadcast')
  const broadcast = new BroadcastChannel<string>({ key: `gc:${crypto.randomUUID()}` })
  broadcast.onClose(() => fired('broadcast', 'onClose'))
  return broadcast
}

async function onGcFunction() {
  recordContextClose('function')
  return async () => 'pong'
}

async function onGcFileDownload() {
  recordContextClose('file-download')
  return download(openStream('file-download'), { name: 'gc.txt', type: 'text/plain' })
}

async function onGcBlobDownload() {
  recordContextClose('blob-download')
  return download(openStream('blob-download'), { type: 'text/plain' })
}

async function onGcPendingPromise() {
  recordContextClose('pending-promise')
  return { promise: new Promise<string>(() => {}) }
}

async function onGcPromise() {
  recordContextClose('promise')
  return { promise: Promise.resolve('resolved') }
}

async function onGcFile() {
  recordContextClose('file')
  return new File(['file'], 'gc.txt', { type: 'text/plain' })
}

async function onGcBlob() {
  recordContextClose('blob')
  return new Blob(['blob'], { type: 'text/plain' })
}

async function onGcSubject() {
  recordContextClose('subject')
  return new Subject<string>()
}

async function onGcObservable() {
  recordContextClose('observable')
  return new Observable<string>(() => {})
}

/** A channel that passes on what the page's Observable emits, and an Observable that emits every 100 ms. */
async function onGcListened(fromPage: Observable<number>) {
  recordContextClose('listened')
  const channel = new Channel<never, (tick: number) => void>()
  const subscription = fromPage.pipe(filter(() => true)).subscribe((tick) => channel.send(tick))
  channel.onClose(() => subscription.unsubscribe())
  return { channel, observable: interval(100) }
}
