export { testStreaming, testStreamingRequestContext }

import { readdirSync, readFileSync } from 'node:fs'
import { page, test, expect, expectLog, autoRetry, getServerUrl } from '@brillout/test-e2e'
import { navigate, getResult, expectServerError, withRoute } from '../../e2e-utils'
import { resetServerState, serverState, serverMemory } from '../../control'
import type { LaneView } from '../../lane'

const stallWarning = 'read all of the streams a call returned concurrently'

function testStreamingRequestContext() {
  test('streaming: concurrent generators read their own request context after yielding', async () => {
    await navigate(`${getServerUrl()}/streaming`)
    await page.click('#test-request-context')
    await autoRetry(async () => {
      expect(await getResult('#streaming-result')).deep.equal([
        ['alice', 'alice', 'alice'],
        ['bob', 'bob', 'bob'],
      ])
    })
  })
}

function testStreaming(lane: LaneView) {
  const { inDocker } = lane
  if (!lane.isDev) {
    test("streaming: a call whose streams code can't load rejects with ConnectionError, and the next call loads it", async () => {
      await navigate(`${getServerUrl()}/streaming`)
      const streamsScript = findClientScript(stallWarning)
      let requests = 0
      await withRoute(
        `**/${streamsScript}`,
        (route) => {
          if (++requests === 1) return route.fulfill({ status: 503 })
          return route.fallback()
        },
        retryStreamCall,
      )
      expect(requests).toBe(2)
      expectLog('the server responded with a status of 503')
    })
  }

  test('streaming: ReadableStream return', async () => {
    await navigate(`${getServerUrl()}/streaming`)

    await page.click('#test-readable-stream')
    await autoRetry(async () => {
      const result = await getResult('#streaming-result')
      expect(result.content).toBe('hello stream')
      expect(result.chunkCount).greaterThanOrEqual(1)
    })
  })

  test('streaming: AsyncGenerator return', async () => {
    await page.click('#test-async-generator')
    await autoRetry(async () => {
      const result = await getResult('#streaming-result')
      expect(result).deep.equal({ values: [1, 2, 3, 4, 5], count: 5 })
    })
  })

  test('streaming: generator with metadata', async () => {
    await page.click('#test-generator-with-meta')
    await autoRetry(async () => {
      const result = await getResult('#streaming-result')
      expect(result.messages).deep.equal(['hello', 'world'])
      expect(result.timestamp).toBe(1234567890)
      expect(result.tags).deep.equal(['a', 'b'])
    })
  })

  test('streaming: empty generator', async () => {
    await page.click('#test-empty-generator')
    await autoRetry(async () => {
      const result = await getResult('#streaming-result')
      expect(result).deep.equal({ values: [], count: 0 })
    })
  })

  test('streaming: delayed ReadableStream arrives over time', async () => {
    await page.click('#test-delayed-stream')
    await autoRetry(async () => {
      const result = await getResult('#streaming-result')
      expect(result.chunks.length).greaterThanOrEqual(1)
    })
    await autoRetry(async () => {
      const result = await getResult('#streaming-result')
      expect(result.done).toBe(true)
      expect(result.chunks).deep.equal(['chunk1', 'chunk2', 'chunk3'])
    })
  })

  test('streaming: delayed AsyncGenerator yields values over time', async () => {
    await page.click('#test-delayed-generator')
    await autoRetry(async () => {
      const result = await getResult('#streaming-result')
      expect(result.done).toBe(true)
      expect(result.values).deep.equal(['alpha', 'beta', 'gamma', 'delta'])
    })
  })

  test('streaming: delayed generator with metadata', async () => {
    await page.click('#test-delayed-generator-meta')
    await autoRetry(async () => {
      const result = await getResult('#streaming-result')
      expect(result.done).toBe(true)
      expect(result.label).toBe('countdown')
      expect(result.values).deep.equal([3, 2, 1, 0])
    })
  })

  test('streaming: ReadableStream with metadata in object', async () => {
    await page.click('#test-stream-with-meta')
    await autoRetry(async () => {
      const result = await getResult('#streaming-result')
      expect(result.chunks).deep.equal(['foo', 'bar', 'baz'])
      expect(result.count).toBe(3)
    })
  })

  test('streaming: two generators multiplexed', async () => {
    await resetServerState()
    await page.click('#test-two-generators')
    await autoRetry(async () => {
      const result = await getResult('#streaming-result')
      expect(result.first).deep.equal([1, 2, 3])
      expect(result.second).deep.equal([10, 20, 30])
    })
    await autoRetry(async () => {
      const state = await serverState()
      expect(state.twoGeneratorsClosed).not.toBe('')
    })
  })

  test('streaming: stream + generator multiplexed', async () => {
    await resetServerState()
    await page.click('#test-stream-and-generator')
    await autoRetry(async () => {
      const result = await getResult('#streaming-result')
      expect(result.chunks).deep.equal(['hi'])
      expect(result.values).deep.equal([1])
    })
    await autoRetry(async () => {
      const state = await serverState()
      expect(state.streamAndGeneratorClosed).not.toBe('')
    })
  })

  test('streaming: multiple promises multiplexed', async () => {
    await resetServerState()
    await page.click('#test-multiple-promises')
    // Fast promise should resolve first
    await autoRetry(async () => {
      const result = await getResult('#streaming-result')
      expect(result.fast).toBe('quick')
      expect(result.updates).deep.equal(['fast'])
      expect(result.slow).toBe(undefined)
    })
    // Then slow resolves
    await autoRetry(async () => {
      const result = await getResult('#streaming-result')
      expect(result.fast).toBe('quick')
      expect(result.slow).toBe('delayed')
      expect(result.label).toBe('promises')
      expect(result.updates).deep.equal(['fast', 'slow'])
    })
    // onClose fires after all streams complete
    await autoRetry(async () => {
      const state = await serverState()
      expect(state.multiplePromisesClosed).not.toBe('')
    })
  })

  test('streaming: stream + promise deadlock — promise unblocks when stream is consumed', async () => {
    // Start: makes the call but does NOT consume the stream yet
    await page.click('#test-stream-promise-deadlock-start')

    // Promise must stay pending while the stream is unconsumed
    await autoRetry(async () => {
      const result = await getResult('#streaming-result')
      expect(result.promisePending).toBe(true)
      expect(result.streamDone).toBe(false)
    })

    // Consume: drains the 2 MB stream, unblocking the promise frame
    await page.click('#test-stream-promise-deadlock-consume')

    // After the stream is consumed the pipeline uncorks and the promise resolves
    await autoRetry(async () => {
      const result = await getResult('#streaming-result')
      expect(result.promiseResolved).toBe(true)
      expect(result.streamDone).toBe(true)
      expect(result.byteCount).toBe(32 * 64 * 1024) // 2 MB
    })
  })

  test('streaming: cancel generator + promise — chunks arrive incrementally', async () => {
    await resetServerState()

    await page.click('#test-mixed-endless-cancel')

    // First gen value should render before all 3 are received
    await autoRetry(async () => {
      const result = await getResult('#streaming-result')
      expect(result.genValues.length).greaterThanOrEqual(1)
      expect(result.steps).toContain('gen-0')
    })

    await autoRetry(async () => {
      const result = await getResult('#streaming-result')
      expect(result.steps).toContain('gen-cancelled')
    })

    const result = await getResult('#streaming-result')
    expect(result.genValues).lengthOf(3)
    expect(result.steps).toContain('gen-0')
    expect(result.steps).toContain('gen-1')
    expect(result.steps).toContain('gen-2')
    expect(result.steps).toContain('promise-resolved')
    expect(result.steps).toContain('gen-cancelled')

    // After all consumers done, onClose should fire
    await autoRetry(async () => {
      const state = await serverState()
      expect(state.mixedEndless).toBe('cleaned-up')
      expect(state.mixedEndlessClosed).not.toBe('')
    })
  })

  test('streaming: asymmetric generators — fast done while slow still running', async () => {
    await page.click('#test-asymmetric-generators')
    await autoRetry(async () => {
      const result = await getResult('#streaming-result')
      expect(result.fastValues).deep.equal(['fast-done'])
      expect(result.slowValues).deep.equal(['slow-0', 'slow-1', 'slow-2'])
      expect(result.fastDoneBeforeSlowFinished).toBe(true)
    })
  })

  test('streaming: abort(res) on multiplexed return object', async () => {
    await resetServerState()
    await page.click('#test-abort-multiplexed')
    await autoRetry(async () => {
      const result = await getResult('#streaming-result')
      expect(result.isAbort).toBe(true)
      expect(result.error).toContain('Aborted telefunction call')
      expect(result.slowErr?.isAbort).toBe(true)
      expect(result.slowErr?.error).toContain('Aborted telefunction call')
      expect(result.genValues).lengthOf(2)
    })
    await autoRetry(async () => {
      const state = await serverState()
      expect(state.mixedEndless).toBe('cleaned-up')
      expect(state.mixedEndlessClosed).not.toBe('')
    })
  })

  test('streaming: generator Abort() mid-stream', async () => {
    await page.click('#test-generator-abort-midstream')
    await autoRetry(async () => {
      const result = await getResult('#streaming-result')
      expect(result.error).toBe(true)
      expect(result.isAbort).toBe(true)
      expect(result.values).deep.equal(['before-abort'])
    })
  })

  test('streaming: generator Abort() with value mid-stream', async () => {
    await page.click('#test-generator-abort-with-value')
    await autoRetry(async () => {
      const result = await getResult('#streaming-result')
      expect(result.error).toBe(true)
      expect(result.isAbort).toBe(true)
      expect(result.abortValue).deep.equal({ reason: 'not-allowed', code: 403 })
      expect(result.values).deep.equal(['before-abort'])
    })
  })

  test('streaming: generator bug mid-stream', async () => {
    await page.click('#test-generator-bug-midstream')
    await autoRetry(async () => {
      const result = await getResult('#streaming-result')
      expect(result.error).toBe(true)
      expect(result.isBug).toBe(true)
      expect(result.message).toContain('Internal Server Error')
      expect(result.values).deep.equal(['before-bug'])
    })
  })

  test('streaming: a generator that throws a non-object ends its stream as a bug, and the server reports the mistake', async () => {
    await page.click('#test-generator-throws-non-object')
    await autoRetry(async () => {
      const result = await getResult('#streaming-result')
      expect(result.error).toBe(true)
      expect(result.isBug).toBe(true)
      expect(result.values).deep.equal(['before-bug'])
    })
    expectLog('threw a non-object error')
  })

  test('streaming: Abort in one producer aborts all multiplexed streaming values', async () => {
    await page.click('#test-abort-one-of-many-streaming-values')
    await autoRetry(async () => {
      const result = await getResult('#streaming-result')
      expect(result.abortingValues).deep.equal(['abort-0'])
      expect(result.otherValues.length).greaterThan(0)
      expect(result.streamChunks.length).greaterThan(0)
      expect(result.obsValues.length).greaterThan(0)
      expect(result.subjectValues.length).greaterThan(0)
      expect(result.abortingErr?.isAbort).toBe(true)
      expect(result.otherErr?.isAbort).toBe(true)
      expect(result.streamErr?.isAbort).toBe(true)
      expect(result.promiseErr?.isAbort).toBe(true)
      expect(result.obsErr?.isAbort).toBe(true)
      expect(result.subjectErr?.isAbort).toBe(true)
      const abortValue = { reason: 'stream-abort', code: 101 }
      expect(result.abortingErr?.abortValue).deep.equal(abortValue)
      expect(result.otherErr?.abortValue).deep.equal(abortValue)
      expect(result.streamErr?.abortValue).deep.equal(abortValue)
      expect(result.promiseErr?.abortValue).deep.equal(abortValue)
      expect(result.obsErr?.abortValue).deep.equal(abortValue)
      expect(result.subjectErr?.abortValue).deep.equal(abortValue)
    })
  })

  test('streaming: channel listener Abort aborts sibling streaming values too', async () => {
    await page.click('#test-channel-abort-aborts-sibling-streaming-values')
    await autoRetry(async () => {
      const result = await getResult('#streaming-result')
      expect(result.firstValues.length).greaterThan(0)
      expect(result.secondValues.length).greaterThan(0)
      expect(result.streamChunks.length).greaterThan(0)
      expect(result.firstErr?.isAbort).toBe(true)
      expect(result.secondErr?.isAbort).toBe(true)
      expect(result.streamErr?.isAbort).toBe(true)
      expect(result.firstErr?.abortValue).deep.equal({ reason: 'channel-listener-abort', code: 7 })
      expect(result.secondErr?.abortValue).deep.equal({ reason: 'channel-listener-abort', code: 7 })
      expect(result.streamErr?.abortValue).deep.equal({ reason: 'channel-listener-abort', code: 7 })
      expect(result.channelSendErr?.isAbort).toBe(true)
      expect(result.channelSendErr?.abortValue).deep.equal({ reason: 'channel-listener-abort', code: 7 })
      expect(result.channelCloseErr?.isAbort).toBe(true)
      expect(result.channelCloseErr?.abortValue).deep.equal({ reason: 'channel-listener-abort', code: 7 })
    })
  })

  if (lane.stream !== 'channel') {
    // Half-duplex: browser withholds the response until upload completes,
    // so progress updates arrive simultaneously on the client side.
    // When full duplex is supported, client duration will exceed server duration
    // and the assertion below should be inverted.
    test('streaming: upload with progress (half duplex)', async () => {
      await navigate(`${getServerUrl()}/streaming`)
      await page.click('#test-upload-progress')
      await autoRetry(async () => {
        const result = await getResult('#streaming-result')
        expect(result.done).toBe(true)
        expect(result.updates.length).greaterThan(1)
        const first = result.updates[0]
        const last = result.updates[result.updates.length - 1]
        expect(first.bytesRead).toBe(0)
        expect(first.totalSize).toBe(10_000_000)
        expect(last.bytesRead).toBe(10_000_000)
        expect(last.totalSize).toBe(10_000_000)
        for (let i = 1; i < result.updates.length; i++) {
          expect(result.updates[i].bytesRead).greaterThan(result.updates[i - 1].bytesRead)
        }
        const firstMs: number = first.clientMs
        const lastMs: number = last.clientMs
        expect(lastMs - firstMs).lessThan(last.duration)
      })
    })
  }

  if (lane.stream !== 'channel') {
    test('streaming: an unread returned stream past 1 MiB stops the other, until it is read too', async () => {
      await navigate(`${getServerUrl()}/streaming`)
      await page.click('#test-unread-stream-stops-the-other')
      await autoRetry(async () => {
        const result = await getResult('#streaming-result')
        expect(result.firstBytesWhileSecondUnread).lessThan(2 * 1024 * 1024)
        expect(result.firstBytes).toBe(2 * 1024 * 1024)
        expect(result.secondBytes).toBe(2 * 1024 * 1024)
      })
    })

    test('streaming: cancelling the unread stream that stops the other lets the other go on', async () => {
      await navigate(`${getServerUrl()}/streaming`)
      await page.click('#test-unread-stream-cancelled')
      await autoRetry(async () => {
        expect(await getResult('#streaming-result')).deep.equal({ firstBytes: 2 * 1024 * 1024 })
      })
      expect(() => expectLog(stallWarning)).throw()
    })

    test('streaming: aborting a call whose unread stream stops the other ends the other', async () => {
      await navigate(`${getServerUrl()}/streaming`)
      await page.click('#test-stalled-call-aborted')
      await autoRetry(async () => {
        expect((await getResult('#streaming-result')).error).to.be.a('string')
      })
    })

    test('streaming: a page held up by an unread stream for seconds is told what to do', async () => {
      await navigate(`${getServerUrl()}/streaming`)
      await page.click('#test-stall-warning')
      await autoRetry(
        async () => {
          expect(await getResult('#streaming-result')).deep.equal({ firstBytes: 2 * 1024 * 1024 })
        },
        { timeout: 15_000 },
      )
      expectLog(stallWarning)
    })

    test('streaming: a page reading every stream, however slowly, gets no warning', async () => {
      await navigate(`${getServerUrl()}/streaming`)
      await page.click('#test-second-stream-read-slowly')
      await autoRetry(
        async () => {
          expect(await getResult('#streaming-result')).deep.equal({
            firstBytes: 2 * 1024 * 1024,
            secondBytes: 2 * 1024 * 1024,
          })
        },
        { timeout: 20_000 },
      )
      expect(() => expectLog(stallWarning)).throw()
    })

    test('streaming: a large stream stays bounded while the call waits for a slow file beside it', async () => {
      await navigate(`${getServerUrl()}/streaming`)
      await page.click('#test-file-beside-large-stream')
      await autoRetry(async () => {
        expect(await getResult('#streaming-result')).deep.equal({
          fileBytes: [7],
          streamBytes: 32 * 1024 * 1024,
        })
        expect(Number((await serverState()).fileBesideStreamPulls)).at.most(64)
      })
    })
  }

  test("streaming: a long-lived returned stream doesn't grow the server's heap with each chunk", async () => {
    await navigate(`${getServerUrl()}/streaming`)
    const before = (await serverMemory(lane)).heapUsed
    await page.click('#test-many-tiny-chunks')
    await autoRetry(async () => expect((await getResult('#streaming-result')).chunks).toBe(200_000), {
      timeout: 60_000,
    })
    // What the page hasn't acknowledged yet stays held, a moment over SSE, so what counts is where it settles.
    await autoRetry(
      async () => {
        expect((await serverMemory(lane)).heapUsed - before).lessThan(16 * 1024 * 1024)
      },
      { timeout: 10_000 },
    )
    await page.click('#test-many-tiny-chunks-cancel')
  })

  test("streaming: transferring one returned stream's chunks to a Web Worker leaves the other stream's chunks intact", async () => {
    await navigate(`${getServerUrl()}/streaming`)
    await page.click('#test-two-streams-to-worker')
    await autoRetry(async () => {
      const result = await getResult('#streaming-result')
      expect(result).deep.equal({ sums: { first: 8 * 1024, second: 2 * 8 * 1024 } })
    })
  })

  if (lane.stream !== 'channel') {
    test('streaming: a returned stream of one 256 MiB chunk reaches the page whole', async () => {
      await navigate(`${getServerUrl()}/streaming`)
      await page.click('#test-one-large-returned-chunk')
      let result: { bytes: number } | undefined
      await autoRetry(
        async () => {
          result = await getResult('#streaming-result')
        },
        { timeout: 50_000 },
      )
      expect(result!.bytes).toBe(256 * 1024 * 1024)
    })
  }

  for (const order of ['finish-first', 'cancel-first'] as const) {
    test(`streaming: the server stops producing a returned stream the page cancels while it reads another to its end (${order})`, async () => {
      await navigate(`${getServerUrl()}/streaming`)
      await page.click(`#test-finished-and-cancelled-streams-${order}`)
      let key: string | null = null
      await autoRetry(async () => {
        key = (await getResult('#streaming-result')).key
      })
      await autoRetry(async () => {
        const state = await serverState()
        expect(state[`endless_${key}`]).toBe('cancelled')
      })
    })
  }

  test('streaming: cancelling a returned stream that failed, or a generator whose finally throws, leaves the server answering', async () => {
    await navigate(`${getServerUrl()}/streaming`)
    await resetServerState()
    await page.click('#test-cancel-failed-streams')
    await autoRetry(async () => {
      const result = await getResult('#streaming-result')
      expect(result.errors).to.have.length(2)
      expect(result.errors).not.to.include('none')
      expect(result.nextCall).deep.equal([1, 2, 3, 4, 5])
    })
    // The page's cancel returned the generator: its `finally` ran.
    if (!lane.seesStreamCancel) return
    await autoRetry(async () => {
      expect((await serverState()).generatorFinallyThrowsRan).toBe('true')
    })
  })

  if (lane.stream === 'channel') {
    test('streaming: channel values arrive whole across parts and preserve empty response chunks', async () => {
      await navigate(`${getServerUrl()}/streaming`)
      await page.click('#test-values-larger-than-a-part')
      await autoRetry(
        async () => {
          expect(await getResult('#streaming-result')).deep.equal({
            yielded: ['x * 3e6', 'done'],
            resolved: 'y * 3e6',
            chunks: [[1], [], [2]],
          })
        },
        { timeout: 20_000 },
      )
    })

    test("streaming: an upload chunk that isn't a Uint8Array fails the upload, and the page's console says so", async () => {
      await navigate(`${getServerUrl()}/streaming`)
      await page.click('#test-upload-chunk-not-bytes')
      await autoRetry(async () => {
        const result = await getResult('#streaming-result')
        expect(result.read).not.toBe('read whole')
        expect(result.call === 'resolved' ? result.read : result.call).toBeTruthy()
      })
      expectLog('Stream chunks given to a telefunction must be Uint8Array.', {
        filter: (log) => log.logSource === 'Browser Error',
      })
    })
  }

  test('streaming: a call whose stream is returned beside a value that fails to serialize rejects as a bug, and the stream is cancelled', async () => {
    await navigate(`${getServerUrl()}/streaming`)
    await resetServerState()
    await page.click('#test-stream-then-circular')
    await autoRetry(async () => {
      expect((await getResult('#streaming-result')).error).toContain('Internal Server Error')
    })
    await autoRetry(async () => {
      expect((await serverState()).streamThenCircularCancelled).toBe('true')
    })
    expectServerError('Cannot serialize value returned by telefunction onStreamThenCircular()', inDocker)
  })
}

/** A call that fails to load the streams code, then a call that loads it. */
async function retryStreamCall() {
  await page.click('#test-readable-stream')
  await autoRetry(async () => {
    expect(await getResult('#streaming-result')).deep.equal({ connectionError: true })
  })
  await page.click('#test-readable-stream')
  await autoRetry(async () => {
    expect((await getResult('#streaming-result')).content).toBe('hello stream')
  })
}

/** The path of the one script of the client build that holds `text`. */
function findClientScript(text: string): string {
  const dir = new URL('./dist/nested/client/', import.meta.url)
  const files = readdirSync(dir, { recursive: true, encoding: 'utf8' })
  const scripts = files.filter(
    (file) => file.endsWith('.js') && readFileSync(new URL(file, dir), 'utf8').includes(text),
  )
  expect(scripts.length).toBe(1)
  return scripts[0]!
}
