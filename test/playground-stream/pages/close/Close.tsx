export { Close }

import React, { useEffect, useRef, useState } from 'react'
import { Abort, close } from 'telefunc/client'
import type { ClientChannel } from 'telefunc'
import {
  onServerClose,
  onMixedForClose,
  onCloseGen,
  onIdleGen,
  onCloseStream,
  onCloseChannel,
  onKeptChannel,
  onChannelTheServerCloses,
  onAbortedChannel,
  onCloseUnreturned,
  onCloseFn,
  onCloseChannelOnClose,
  onCloseStreamAndChannelOnClose,
  onClosePassedFnOnClose,
  onGcPassedFnOnClose,
  onEditDocument,
} from './Close.telefunc'

function Close() {
  const [hydrated, setHydrated] = useState(false)
  const [result, setResult] = useState<string>('')
  const pendingChannelRef = useRef<ClientChannel | null>(null)
  const keptChannelRef = useRef<ClientChannel | null>(null)
  const pendingPassedFnRef = useRef<object | null>(null)
  useEffect(() => setHydrated(true), [])

  return (
    <div>
      {hydrated && <span id="hydrated" />}
      <pre id="close-result">{result}</pre>

      <button
        id="test-server-close"
        onClick={async () => {
          const values = []
          for await (const value of onServerClose()) values.push(value)
          setResult(JSON.stringify({ values }))
        }}
      >
        Server: getContext().close()
      </button>

      <IdleGenerator />

      <h2>Generator</h2>

      <button
        id="test-close-gen"
        onClick={async () => {
          setResult('')
          const gen = onCloseGen()
          const values: string[] = []
          const first = await gen.next()
          if (!first.done) values.push(first.value)
          close(gen)
          let nextDone: boolean | null = null
          let error: string | null = null
          try {
            const r = await gen.next()
            nextDone = r.done ?? null
          } catch (e: any) {
            error = e.message
          }
          setResult(JSON.stringify({ method: 'close(gen)', values, nextDone, error }))
        }}
      >
        Generator: close(gen)
      </button>

      <h2>Stream</h2>

      <button
        id="test-close-stream"
        onClick={async () => {
          setResult('')
          const stream = await onCloseStream()
          const reader = stream.getReader()
          const decoder = new TextDecoder()
          const chunks: string[] = []
          const first = await reader.read()
          if (!first.done) chunks.push(decoder.decode(first.value, { stream: true }))
          close(stream)
          let nextDone: boolean | null = null
          let error: string | null = null
          try {
            const r = await reader.read()
            nextDone = r.done ?? null
          } catch (e: any) {
            error = e.message
          }
          setResult(JSON.stringify({ method: 'close(stream)', chunks, nextDone, error }))
        }}
      >
        Stream: close(stream)
      </button>

      <h2>Channel</h2>

      <button
        id="test-close-channel"
        onClick={async () => {
          setResult('')
          const channel = await onCloseChannel()
          let channelCloseClean: boolean | null = null
          const channelClosed = new Promise<void>((resolve) => {
            channel.onClose((err) => {
              channelCloseClean = err === null
              resolve()
            })
          })
          close(channel)
          await channelClosed
          setResult(JSON.stringify({ method: 'close(channel)', channelCloseClean }))
        }}
      >
        Channel: close(channel)
      </button>

      <button
        id="test-keep-channel"
        onClick={async () => {
          setResult('')
          keptChannelRef.current = await onKeptChannel()
          setResult(JSON.stringify({ method: 'keep(channel)' }))
        }}
      >
        Channel: keep it open
      </button>

      <button
        id="test-channel-the-server-closes"
        onClick={async () => {
          setResult('')
          const channel = await onChannelTheServerCloses()
          // A cleanup that is still running when the user closes the tab.
          channel.onClose(() => new Promise(() => {}))
          setResult(JSON.stringify({ method: 'the server closes the channel' }))
        }}
      >
        Channel: the server closes it
      </button>

      <button
        id="test-aborted-channel"
        onClick={async () => {
          setResult('')
          const channel = await onAbortedChannel()
          channel.onClose((err) => {
            setResult(
              JSON.stringify({
                method: 'aborted channel',
                abortValue: err instanceof Abort ? err.abortValue : (err?.name ?? 'none'),
              }),
            )
          })
        }}
      >
        Channel: aborted before it was returned
      </button>

      <button
        id="test-close-unreturned"
        onClick={async () => {
          setResult('')
          setResult(JSON.stringify({ method: 'close() unreturned', ...(await onCloseUnreturned()) }))
        }}
      >
        Channel: close() of one never returned
      </button>

      <h2>Function</h2>

      <button
        id="test-close-fn"
        onClick={async () => {
          setResult('')
          const retFn = await onCloseFn(() => {})
          // Call before close — must succeed
          await retFn()
          close(retFn)
          // Call after close — must throw
          let errorAfterClose: string | null = null
          try {
            await retFn()
          } catch (e: any) {
            errorAfterClose = e.message
          }
          setResult(JSON.stringify({ method: 'close(fn)', errorAfterClose }))
        }}
      >
        Fn: close(fn)
      </button>

      <h2>Edit a document</h2>

      <button
        id="test-edit-document"
        onClick={async () => {
          setResult('')
          setResult(JSON.stringify(await onEditDocument()))
        }}
      >
        Edit the document
      </button>

      <h2>Channel onClose ordering</h2>

      <button
        id="test-close-channel-onclose"
        onClick={async () => {
          setResult('')
          const channel = await onCloseChannelOnClose()
          const channelClosed = new Promise<void>((resolve) => {
            channel.onClose(() => resolve())
          })
          channel.close()
          await channelClosed
          setResult(JSON.stringify({ method: 'close(channel-onclose)', done: true }))
        }}
      >
        Channel: context.onClose waits for channel
      </button>

      <h2>Stream + Channel onClose ordering</h2>

      <button
        id="test-close-stream-channel-onclose"
        onClick={async () => {
          setResult('')
          const { stream, channel } = await onCloseStreamAndChannelOnClose()
          const reader = stream.getReader()
          const decoder = new TextDecoder()
          const chunks: string[] = []
          while (true) {
            const { done, value } = await reader.read()
            if (done) break
            chunks.push(decoder.decode(value, { stream: true }))
          }
          // Stream is done but channel is still open
          setResult(JSON.stringify({ method: 'close(stream-channel-onclose)', phase: 'stream-done', chunks }))
          // Store channel ref so the close button can access it
          pendingChannelRef.current = channel
        }}
      >
        Stream + Channel: context.onClose waits for both
      </button>
      <button
        id="test-close-stream-channel-close-now"
        onClick={async () => {
          const channel = pendingChannelRef.current
          if (!channel) return
          pendingChannelRef.current = null
          const channelClosed = new Promise<void>((resolve) => {
            channel.onClose(() => resolve())
          })
          channel.close()
          await channelClosed
          setResult(JSON.stringify({ method: 'close(stream-channel-onclose)', phase: 'all-done' }))
        }}
      >
        Close channel now
      </button>

      <h2>Passed function onClose ordering</h2>

      <button
        id="test-close-passed-fn-onclose"
        onClick={async () => {
          setResult('')
          const call = onClosePassedFnOnClose(() => {})
          await call
          // Telefunc returned — the request-side channel backing the callback is still open
          pendingPassedFnRef.current = call
          setResult(JSON.stringify({ method: 'close(passed-fn-onclose)', phase: 'returned' }))
        }}
      >
        Passed fn: context.onClose waits for request channel
      </button>
      <button
        id="test-close-passed-fn-close-now"
        onClick={async () => {
          const call = pendingPassedFnRef.current
          if (!call) return
          pendingPassedFnRef.current = null
          await close(call)
          setResult(JSON.stringify({ method: 'close(passed-fn-onclose)', phase: 'closed' }))
        }}
      >
        Close the call with the passed fn
      </button>

      <h2>Passed function GC cleanup</h2>

      <button
        id="test-gc-passed-fn-onclose"
        onClick={async () => {
          setResult('')
          // Pass a throwaway callback and keep no reference to it or the result. The server's
          // stub becomes collectable; a forced server GC must then close the request-side channel
          // and fire context.onClose — with no explicit close() from the client.
          await onGcPassedFnOnClose(() => {})
          setResult(JSON.stringify({ method: 'gc(passed-fn-onclose)', phase: 'returned' }))
        }}
      >
        Passed fn: context.onClose fires after server GC
      </button>

      <h2>{'Mixed: { generator, stream, channel, fn }'}</h2>

      <button
        id="test-close-mixed"
        onClick={async () => {
          setResult('')

          // Pass a callback — server calls it immediately to prove fn round-trip
          const messages: string[] = []
          const result = await onMixedForClose((msg) => {
            messages.push(msg)
          })

          const { generator, stream, channel, fn: retFn } = result

          // Attach channel onClose before close(result) fires
          let channelCloseClean: boolean | null = null
          const channelClosed = new Promise<void>((resolve) => {
            channel.onClose((err) => {
              channelCloseClean = err === null
              resolve()
            })
          })

          // Read first token from generator
          const genValues: string[] = []
          const firstGen = await generator.next()
          if (!firstGen.done) genValues.push(firstGen.value)

          // Read first chunk from stream
          const reader = stream.getReader()
          const decoder = new TextDecoder()
          const chunks: string[] = []
          const firstChunk = await reader.read()
          if (!firstChunk.done) chunks.push(decoder.decode(firstChunk.value, { stream: true }))

          // close(channel) — closes it alone, though the call returned it within an object
          await close(channel)
          const channelClosedAlone = channel.isClosed

          // Call the returned fn once (and await the ack) — proves it's callable before close
          await retFn()

          // close(result) — closes generator, stream AND fn's backing channel
          close(result)

          let genNextDone: boolean | null = null
          let genError: string | null = null
          try {
            const r = await generator.next()
            genNextDone = r.done ?? null
          } catch (e: any) {
            genError = e.message
          }

          let streamReadDone: boolean | null = null
          let streamReadError: string | null = null
          try {
            const { done } = await reader.read()
            streamReadDone = done ?? null
          } catch (e: any) {
            streamReadError = e.message
          }

          await channelClosed

          // Call retFn after close — must throw ChannelClosedError
          let retFnAfterCloseError: string | null = null
          try {
            await retFn()
          } catch (e: any) {
            retFnAfterCloseError = e.message
          }

          setResult(
            JSON.stringify({
              method: 'close(mixed)',
              passedFnMessages: messages,
              genValues,
              genNextDone,
              genError,
              chunks,
              streamReadDone,
              streamReadError,
              channelClosedAlone,
              channelCloseClean,
              retFnAfterCloseError,
            }),
          )
        }}
      >
        Mixed: close(result)
      </button>
    </div>
  )
}

function IdleGenerator() {
  const pending = useRef<Awaited<ReturnType<typeof onIdleGen>> | null>(null)
  const [result, setResult] = useState('')

  async function start(wakeOn: 'onClose' | 'signal', withChannel = false) {
    setResult('')
    pending.current = await onIdleGen(wakeOn, withChannel)
    const first = await pending.current.generator.next()
    setResult(JSON.stringify({ phase: 'started', first }))
  }

  return (
    <div>
      <h2>Idle generator cleanup</h2>
      <pre id="idle-gen-result">{result}</pre>
      <button id="test-idle-gen-onClose" onClick={() => start('onClose')}>
        Start generator waiting for onClose
      </button>
      <button id="test-idle-gen-signal" onClick={() => start('signal')}>
        Start generator waiting for signal
      </button>
      <button id="test-idle-gen-channel" onClick={() => start('signal', true)}>
        Start generator with an active channel
      </button>
      <button
        id="test-idle-gen-cancel"
        onClick={async () => {
          if (!pending.current) return
          const { generator, channel } = pending.current
          const last = await generator.return(undefined)
          // A reply proves the channel still works after cancelling the generator.
          const signalAborted = channel ? await channel.send('ping') : null
          setResult(JSON.stringify({ phase: 'cancelled', last, signalAborted }))
        }}
      >
        Cancel generator
      </button>
      <button
        id="test-idle-gen-close-channel"
        onClick={async () => {
          await pending.current?.channel?.close()
          pending.current = null
          setResult(JSON.stringify({ phase: 'channel-closed' }))
        }}
      >
        Close channel
      </button>
    </div>
  )
}
