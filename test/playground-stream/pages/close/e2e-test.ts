export { testClose }

import { page, test, expect, autoRetry, getServerUrl, sleep } from '@brillout/test-e2e'
import type { WebSocket } from 'playwright-chromium'
import { navigate, getResult, expectServerError } from '../../e2e-utils'
import { resetServerState, serverState, forceServerGc } from '../../control'
import type { LaneView } from '../../lane'
import { decode, messageFrames } from '../../../../packages/telefunc/wire-protocol/wire/frame'
import { TAG } from '../../../../packages/telefunc/wire-protocol/wire/tags'

/** Whether a WebSocket message carries a COMMITTED, a bare READY, alone or among the frames of a message of several. */
function carriesCommitted(message: Buffer): boolean {
  for (const raw of messageFrames(new Uint8Array(message))) {
    const frame = decode(raw)
    if (frame.tag === TAG.READY && frame.payload === null) return true
  }
  return false
}

declare global {
  interface Window {
    /** The page's event stream reached the old wire's FIN, which it holds. */
    holdsTelefuncFin?: boolean
  }
}

function testClose(lane: LaneView) {
  const { inDocker } = lane
  for (const wakeOn of ['onClose', 'signal', 'channel'] as const) {
    // Only a channel wakes a generator the server never learns the page left.
    if (wakeOn !== 'channel' && !lane.seesStreamCancel) continue
    test(`close: idle generator releases its subscription via ${wakeOn}`, async () => {
      await navigate(`${getServerUrl()}/close`)
      await resetServerState()
      await page.click(`#test-idle-gen-${wakeOn}`)

      await autoRetry(async () => {
        const result = await getResult('#idle-gen-result')
        expect(result.first).deep.equal({ value: 'snapshot', done: false })
        const state = await serverState()
        expect(state.idleGenWaiting).toBe('true')
        expect(state.idleGenListeners).toBe('1')
        expect(state.idleGenOnClose).toBe('0')
        expect(state.idleGenSignal).toBe('false')
      })

      await page.click('#test-idle-gen-cancel')
      await autoRetry(async () => {
        const result = await getResult('#idle-gen-result')
        expect(result.phase).toBe('cancelled')
        expect(result.last).deep.equal({ done: true })
        if (wakeOn === 'channel') expect(result.signalAborted).toBe(false)
      })

      if (wakeOn === 'channel') {
        // Cancelling the HTTP body must release only the inline stream's hold.
        const state = await serverState()
        expect(state.idleGenOnClose).toBe('0')
        expect(state.idleGenSignal).toBe('false')
        expect(state.idleGenListeners).toBe('1')
        await page.click('#test-idle-gen-close-channel')
      }

      if (!lane.seesStreamCancel) return
      await autoRetry(async () => {
        const state = await serverState()
        expect(state.idleGenOnClose).toBe('1')
        expect(state.idleGenSignal).toBe('true')
        expect(state.idleGenFinally).toBe('true')
        expect(state.idleGenListeners).toBe('0')
      })
    })
  }

  // ── Targeted: generator ──────────────────────────────────────────────

  test('close: generator — close(gen) terminates cleanly; done=true, no error, finally block runs', async () => {
    await navigate(`${getServerUrl()}/close`)
    await resetServerState()

    await page.click('#test-close-gen')

    await autoRetry(async () => {
      const result = await getResult('#close-result')
      expect(result.method).toBe('close(gen)')
      expect(result.values).deep.equal(['token-0'])
      expect(result.nextDone).toBe(true)
      expect(result.error).toBe(null)
    })
    if (!lane.seesStreamCancel) return
    await autoRetry(async () => {
      const state = await serverState()
      expect(state.closeGenFinallyRan).toBe('true')
    })
  })

  // ── Targeted: stream ─────────────────────────────────────────────────

  test('close: stream — close(stream) terminates cleanly; cancel callback fires on server', async () => {
    await navigate(`${getServerUrl()}/close`)
    await resetServerState()

    await page.click('#test-close-stream')

    await autoRetry(async () => {
      const result = await getResult('#close-result')
      expect(result.method).toBe('close(stream)')
      expect(result.chunks).deep.equal(['chunk-0'])
      expect(result.nextDone).toBe(true)
      expect(result.error).toBe(null)
    })
    if (!lane.seesStreamCancel) return
    await autoRetry(async () => {
      const state = await serverState()
      expect(state.closeStreamCancelled).toBe('true')
    })
  })

  // ── Targeted: channel ────────────────────────────────────────────────

  test('close: channel — close(channel) fires clean onClose on client and server, even before channel acknowledgement', async () => {
    await navigate(`${getServerUrl()}/close`)
    await resetServerState()

    await page.click('#test-close-channel')

    await autoRetry(async () => {
      const result = await getResult('#close-result')
      expect(result.method).toBe('close(channel)')
      expect(result.channelCloseClean).toBe(true)
    })
    await autoRetry(async () => {
      const state = await serverState()
      expect(state.closeChannel_onCloseErr).toBe('none')
    })
  })

  test('close: a page that reloads ends its open channel on the server at once, with ChannelPageLeftError', async () => {
    await navigate(`${getServerUrl()}/close`)
    await resetServerState()
    await page.click('#test-keep-channel')
    await autoRetry(async () => {
      expect((await serverState()).keptChannel).toBe('open')
    })
    await page.reload()
    await autoRetry(
      async () => {
        expect((await serverState()).keptChannel).toBe('ChannelPageLeftError')
      },
      { timeout: 3_000 },
    )
  })

  test("close: a tab closed while the server's close() waits for its cleanup ends that close() with ChannelPageLeftError", async () => {
    await resetServerState()
    const browser = page.context().browser()
    if (!browser) throw new Error('The page runs in no browser to open a tab in')
    const context = await browser.newContext()
    try {
      const tab = await context.newPage()
      try {
        await navigate(`${getServerUrl()}/close`, undefined, tab)
        await tab.click('#test-channel-the-server-closes')
        await autoRetry(async () => {
          expect((await serverState()).channelTheServerCloses).toBe('closing')
        })
      } finally {
        await tab.close({ runBeforeUnload: true })
      }
      await autoRetry(
        async () => {
          expect((await serverState()).channelTheServerCloses).toBe('ChannelPageLeftError')
        },
        { timeout: 3_000 },
      )
    } finally {
      await context.close()
    }
  })

  if (lane.channel === 'upgrade') {
    test('close: a page that reloads while its connection moves to a WebSocket ends its open channel on the server at once, with ChannelPageLeftError', async () => {
      await navigate(`${getServerUrl()}/close`)
      await resetServerState()
      // The page's event stream stops at the old wire's FIN, `data: ` and the FIN frame's base64url: the server moved
      // the channel to the WebSocket, and the page is still switching.
      await page.evaluate(() => {
        const finEvent = 'data: AwAAAAAAAA\n'
        const fetch = globalThis.fetch
        globalThis.fetch = async (input, init) => {
          const response = await fetch(input, init)
          const { body } = response
          if (body === null || !response.headers.get('Content-Type')?.includes('text/event-stream')) return response
          const decoder = new TextDecoder()
          let tail = '\n'
          const holdsFin = new TransformStream<Uint8Array, Uint8Array>({
            async transform(chunk, controller) {
              const text = tail + decoder.decode(chunk, { stream: true })
              tail = text.slice(-finEvent.length)
              if (text.includes(`\n${finEvent}`)) {
                window.holdsTelefuncFin = true
                await new Promise(() => {})
              }
              controller.enqueue(chunk)
            },
          })
          return new Response(body.pipeThrough(holdsFin), response)
        }
      })
      let onMoved!: () => void
      const moved = new Promise<void>((resolve) => (onMoved = resolve))
      const onWebSocket = (ws: WebSocket) => {
        // COMMITTED: the server moved the page's channels to this WebSocket.
        ws.on('framereceived', ({ payload }) => typeof payload !== 'string' && carriesCommitted(payload) && onMoved())
      }
      page.on('websocket', onWebSocket)
      try {
        await page.click('#test-keep-channel')
        await moved
        await page.waitForFunction(() => window.holdsTelefuncFin === true)
      } finally {
        page.off('websocket', onWebSocket)
      }
      expect((await serverState()).keptChannel).toBe('open')
      await page.reload()
      await autoRetry(
        async () => {
          expect((await serverState()).keptChannel).toBe('ChannelPageLeftError')
        },
        { timeout: 3_000 },
      )
    })
  }

  test('close: a channel the server aborted before returning it reaches the client aborted', async () => {
    await navigate(`${getServerUrl()}/close`)
    await page.click('#test-aborted-channel')
    await autoRetry(async () => {
      const result = await getResult('#close-result')
      expect(result.method).toBe('aborted channel')
      expect(result.abortValue).toBe('before-return')
    })
  })

  test('close: a Channel and a BroadcastChannel the server never returned close at once, with a clean onClose', async () => {
    await navigate(`${getServerUrl()}/close`)
    await page.click('#test-close-unreturned')
    await autoRetry(async () => {
      const result = await getResult('#close-result')
      expect(result.method).toBe('close() unreturned')
      for (const closed of [result.channel, result.broadcast]) {
        expect(closed.onCloseErr).toBe('none')
        expect(closed.ms).below(1000)
      }
    })
  })

  // ── Targeted: fn ─────────────────────────────────────────────────────

  test('close: fn — close(fn) closes backing channel; call after close throws ChannelClosedError', async () => {
    await navigate(`${getServerUrl()}/close`)
    await resetServerState()

    await page.click('#test-close-fn')

    await autoRetry(async () => {
      const result = await getResult('#close-result')
      expect(result.method).toBe('close(fn)')
      expect(result.errorAfterClose).toBe('Channel is closed')
    })
    await autoRetry(async () => {
      const state = await serverState()
      // retFn() was called before close
      expect(state.closeFn_retFnCalled).toBe('true')
    })
  })

  test("close: a document's lock that fails to release in context.onClose is reported, and the document opens again", async () => {
    await navigate(`${getServerUrl()}/close`)
    await resetServerState()

    await page.click('#test-edit-document')
    await autoRetry(async () => {
      expect(await getResult('#close-result')).deep.equal({ text: 'Draft' })
    })
    await autoRetry(async () => {
      expect((await serverState())['bug:Could not release the lock']).toBe('reported')
    })
    await page.click('#test-edit-document')
    await autoRetry(async () => {
      expect(await getResult('#close-result')).deep.equal({ text: 'Draft' })
    })
    expectServerError('Could not release the lock', inDocker)
  })

  // ── context.onClose waits for channel to close ───────────────────────

  test('close: channel onClose ordering — context.onClose fires only after channel closes', async () => {
    await navigate(`${getServerUrl()}/close`)
    await resetServerState()

    await page.click('#test-close-channel-onclose')

    await autoRetry(async () => {
      const result = await getResult('#close-result')
      expect(result.method).toBe('close(channel-onclose)')
      expect(result.done).toBe(true)
    })
    await autoRetry(async () => {
      const state = await serverState()
      // context.onClose must have seen the channel already closed
      expect(state.closeChannelOnClose_contextOnClose).toBe('true')
    })
  })

  // ── context.onClose waits for both stream and channel ────────────────

  test('close: stream + channel onClose ordering — context.onClose fires only after channel closes, not after stream ends', async () => {
    await navigate(`${getServerUrl()}/close`)
    await resetServerState()

    await page.click('#test-close-stream-channel-onclose')

    // Wait for stream to complete on client
    await autoRetry(async () => {
      const result = await getResult('#close-result')
      expect(result.method).toBe('close(stream-channel-onclose)')
      expect(result.phase).toBe('stream-done')
      expect(result.chunks).deep.equal(['only-chunk'])
    })

    // Wait 3 seconds — stream is done, channel still open.
    // If context.onClose incorrectly fires after stream end, it would have fired by now.
    await sleep(3000)
    {
      const state = await serverState()
      expect(state.closeStreamChannelOnClose_streamDone).toBe('true')
      expect(state.closeStreamChannelOnClose_contextOnClose).toBe('not-fired')
    }

    // Close the channel
    await page.click('#test-close-stream-channel-close-now')

    // context.onClose fires only after channel closes
    await autoRetry(async () => {
      const result = await getResult('#close-result')
      expect(result.phase).toBe('all-done')
    })
    await autoRetry(async () => {
      const state = await serverState()
      expect(state.closeStreamChannelOnClose_contextOnClose).toBe('true')
    })
  })

  // ── Passed function: context.onClose waits for request-side channel ──

  test('close: passed function onClose ordering — context.onClose does not fire while request-side channel is open', async () => {
    await navigate(`${getServerUrl()}/close`)
    await resetServerState()

    await page.click('#test-close-passed-fn-onclose')

    // Wait for telefunc to return
    await autoRetry(async () => {
      const result = await getResult('#close-result')
      expect(result.method).toBe('close(passed-fn-onclose)')
      expect(result.phase).toBe('returned')
    })

    // Callback was called on server
    await autoRetry(async () => {
      const state = await serverState()
      expect(state.closePassedFnOnClose_callbackCalled).toBe('true')
    })

    // Wait 3 seconds — context.onClose should NOT have fired
    // (request-side channel backing the passed callback is still open)
    await sleep(3000)
    {
      const state = await serverState()
      expect(state.closePassedFnOnClose_contextOnClose).toBe('not-fired')
    }

    // Close the result — closes both response-side and request-side channels
    await page.click('#test-close-passed-fn-close-now')
    await autoRetry(async () => {
      const result = await getResult('#close-result')
      expect(result.phase).toBe('closed')
    })
    await autoRetry(async () => {
      const state = await serverState()
      expect(state.closePassedFnOnClose_contextOnClose).toBe('fired')
    })
  })

  // ── Passed function: context.onClose fires after server GC (no explicit close) ──

  test('close: passed function GC — context.onClose fires after the server GC-reclaims a dropped callback', async () => {
    await navigate(`${getServerUrl()}/close`)
    await resetServerState()

    await page.click('#test-gc-passed-fn-onclose')

    // Telefunc returned and the server invoked the callback.
    await autoRetry(async () => {
      const result = await getResult('#close-result')
      expect(result.method).toBe('gc(passed-fn-onclose)')
      expect(result.phase).toBe('returned')
    })
    await autoRetry(async () => {
      const state = await serverState()
      expect(state.gcPassedFnOnClose_callbackCalled).toBe('true')
    })

    // No explicit close() and no returned reference: the callback's server-side stub is
    // unreachable. Forcing GC must reclaim it, close the request-side channel, and fire
    // context.onClose. Force GC each retry so it keeps trying until the stub is collected.
    await autoRetry(async () => {
      await forceServerGc(lane)
      const state = await serverState()
      expect(state.gcPassedFnOnClose_contextOnClose).toBe('fired')
    })
  })

  // ── Mixed close: { generator, stream, channel, fn } ──────────────────

  test('close: mixed { generator, stream, channel, fn } — close(result) terminates all value types cleanly; passed and returned functions work', async () => {
    await navigate(`${getServerUrl()}/close`)
    await resetServerState()

    await page.click('#test-close-mixed')

    // ── Client-side: all values closed cleanly ──
    await autoRetry(async () => {
      const result = await getResult('#close-result')
      expect(result.method).toBe('close(mixed)')

      // Passed callback was invoked by the server
      expect(result.passedFnMessages).deep.equal(['hello-from-server'])

      // Generator: first token received, then clean termination (done=true, no error)
      expect(result.genValues).deep.equal(['token-0'])
      expect(result.genNextDone).toBe(true)
      expect(result.genError).toBe(null)

      // Stream: first chunk received, then clean termination (done=true)
      expect(result.chunks).deep.equal(['chunk-0'])
      expect(result.streamReadDone).toBe(true)
      expect(result.streamReadError).toBe(null)

      // Channel: closed cleanly with no error
      expect(result.channelCloseClean).toBe(true)

      // Calling the returned fn after close must throw
      expect(result.retFnAfterCloseError).toBe('Channel is closed')
    })

    // ── Server-side: cleanup state reflects clean close of all values ──
    await autoRetry(async () => {
      const state = await serverState()

      // Passed callback was called on server
      expect(state.closeMixed_cbCalled).toBe('true')

      if (lane.seesStreamCancel) {
        // Generator finally block ran (gen.return() propagated to server)
        expect(state.closeMixed_genFinallyRan).toBe('true')

        // Stream cancel callback ran (stream.cancel() propagated to server)
        expect(state.closeMixed_streamCancelled).toBe('true')
      }

      // Channel onClose: closed cleanly (no error)
      expect(state.closeMixed_channel_onCloseErr).toBe('none')

      // Returned fn was called by client before close
      expect(state.closeMixed_retFnCalled).toBe('true')
    })
  })
}
