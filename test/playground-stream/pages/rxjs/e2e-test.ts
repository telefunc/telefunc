export { testRxjs }

import { page, test, expect, autoRetry, getServerUrl, sleep } from '@brillout/test-e2e'
import { navigate, getResult } from '../../e2e-utils'
import { resetServerState, serverState } from '../../control'
import type { LaneView } from '../../lane'

function testRxjs(lane: LaneView) {
  const { inDocker } = lane
  // ── Observable: server → client ──────────────────────────────────────

  test('rxjs: observable — server emits 5 ticks then completes', async () => {
    await navigate(`${getServerUrl()}/rxjs`)

    await page.click('#test-obs-ticks')

    await autoRetry(async () => {
      const result = await getResult('#rxjs-result')
      expect(result.done).toBe(true)
      expect(result.values).deep.equal(['tick-0', 'tick-1', 'tick-2', 'tick-3', 'tick-4'])
    })
  })

  test('rxjs: observable — synchronous emit + complete', async () => {
    await navigate(`${getServerUrl()}/rxjs`)

    await page.click('#test-obs-complete')

    await autoRetry(async () => {
      const result = await getResult('#rxjs-result')
      expect(result.done).toBe(true)
      expect(result.values).deep.equal(['a', 'b'])
    })
  })

  test('rxjs: observable — createClient() with new Telefunc({ telefunctions })', async () => {
    await navigate(`${getServerUrl()}/rxjs/client`)

    await page.click('#test-client-obs')

    await autoRetry(async () => {
      const result = await getResult('#rxjs-result')
      expect(result.done).toBe(true)
      expect(result.values).deep.equal(['a', 'b'])
    })
  })

  test('rxjs: observable — error propagates to client subscriber', async () => {
    await navigate(`${getServerUrl()}/rxjs`)

    await page.click('#test-obs-error')

    await autoRetry(async () => {
      const result = await getResult('#rxjs-result')
      expect(result.values).deep.equal(['ok'])
      // Real error is stripped at the wire — client sees a generic message.
      expect(result.error).toContain('Internal error')
    })
  })

  test('rxjs: observable — close() stops after 2 values', async () => {
    await navigate(`${getServerUrl()}/rxjs`)

    await page.click('#test-obs-close')

    await autoRetry(async () => {
      const result = await getResult('#rxjs-result')
      expect(result.closedAfter).toBe(2)
      expect(result.values.length).toBe(2)
    })
  })

  // ── Subject: bidirectional ───────────────────────────────────────────

  test('rxjs: subject — receives server pushes and client can send', async () => {
    await navigate(`${getServerUrl()}/rxjs`)

    await page.click('#test-subject-bidir')

    // Should receive server pushes and the client-sent value
    await autoRetry(async () => {
      const result = await getResult('#rxjs-result')
      expect(result.received.some((v: string) => v.startsWith('server-'))).toBe(true)
      expect(result.received).toContain('client-hello')
    })
  })

  test('rxjs: subject — close() from client triggers server cleanup', async () => {
    await navigate(`${getServerUrl()}/rxjs`)
    await resetServerState()

    await page.click('#test-subject-close')

    await autoRetry(async () => {
      const result = await getResult('#rxjs-result')
      expect(result.closed).toBe(true)
      expect(result.received.length).greaterThanOrEqual(1)
    })

    await autoRetry(async () => {
      const state = await serverState()
      expect(state.subjectCleanedUp).toBe('true')
    })
  })

  test('rxjs: subject — a handover keeps the history, a later subscription sees the end', async () => {
    await navigate(`${getServerUrl()}/rxjs`)

    await page.click('#test-subject-unsubscribe')

    await autoRetry(async () => {
      const result = await getResult('#rxjs-result')
      expect(result).deep.equal({
        edits: [1, 2],
        late: 'completed',
        completed: true,
        observedAfterThrownAway: false,
      })
    })
  })

  test('rxjs: subject echo — server subscribes and echoes back', async () => {
    await navigate(`${getServerUrl()}/rxjs`)

    await page.click('#test-subject-echo')

    await autoRetry(async () => {
      const result = await getResult('#rxjs-result')
      expect(result.received).deep.equal(['ping', 'pong', 'echo:ping', 'echo:pong'])
    })
  })

  test('rxjs: subject — server-initiated complete propagates to client', async () => {
    await navigate(`${getServerUrl()}/rxjs`)

    await page.click('#test-subject-server-complete')

    await autoRetry(async () => {
      const result = await getResult('#rxjs-result')
      expect(result.completed).toBe(true)
      expect(result.received).toContain('before-complete')
    })
  })

  // ── Shared subject: multicast ────────────────────────────────────────
  // Skipped in docker: the server-side `Subject` is a plain JS object whose subscriber
  // list lives in one process. Round-robin puts client A and B on different instances,
  // so A's `subscribe` and B's `next` operate on different Subject instances. Cross-
  // instance multicast would require Redis pub/sub bridging the Subject — out of scope.
  if (!inDocker) {
    test('rxjs: shared subject — client A sends, client B receives', async () => {
      await navigate(`${getServerUrl()}/rxjs`)

      await page.click('#test-shared-subject')

      await autoRetry(async () => {
        const result = await getResult('#rxjs-result')
        // s1 sent 'from-s1' — s2 should have received it
        expect(result.received2).toContain('from-s1')
        // s2 sent 'from-s2' — s1 should have received it
        expect(result.received1).toContain('from-s2')
      })
    })
  }

  // ── Observable: client → server ──────────────────────────────────────

  test('rxjs: observable client→server — server receives all values', async () => {
    await navigate(`${getServerUrl()}/rxjs`)
    await resetServerState()

    await page.click('#test-obs-from-client')

    await autoRetry(async () => {
      const result = await getResult('#rxjs-result')
      expect(result.serverReceived).deep.equal(['a', 'b', 'c'])
    })

    await autoRetry(async () => {
      const state = await serverState()
      expect(state.clientObsCompleted).toBe('true')
    })
  })

  // ── Subject: multiple local subscriptions ────────────────────────────

  test('rxjs: subject — multiple local subscribers both receive all values', async () => {
    await navigate(`${getServerUrl()}/rxjs`)

    await page.click('#test-subject-multi-sub')

    await autoRetry(async () => {
      const result = await getResult('#rxjs-result')
      expect(result.sub1).deep.equal([1, 2, 3])
      expect(result.sub2).deep.equal([1, 2, 3])
      expect(result.completed1).toBe(true)
      expect(result.completed2).toBe(true)
    })
  })

  // ── Server-initiated error propagation ─────────────────────────────
  test('rxjs: observable — server calls subscriber.error(), client subscription errors', async () => {
    await navigate(`${getServerUrl()}/rxjs`)

    await page.click('#test-obs-server-error')

    await autoRetry(async () => {
      const result = await getResult('#rxjs-result')
      expect(result.values).deep.equal(['before-error'])
      // Real error is stripped over the wire and replaced with a generic
      // message — actual error is logged server-side only
      expect(result.error).toContain('Internal error')
    })
  })

  test('rxjs: subject — server calls subject.error(), client subscription errors', async () => {
    await navigate(`${getServerUrl()}/rxjs`)

    await page.click('#test-subject-server-error')

    await autoRetry(async () => {
      const result = await getResult('#rxjs-result')
      expect(result.received).toContain('before-error')
      expect(result.error).toContain('Internal error')
      expect(result.late.length).toBe(1)
      expect(result.late[0]).toContain('Internal error')
    })
  })

  test('rxjs: subject arg — server without error handler survives client-errored Subject', async () => {
    await navigate(`${getServerUrl()}/rxjs`)
    await resetServerState()

    await page.click('#test-subject-arg-no-handler')

    // Server received the value before the client errored the Subject
    await autoRetry(async () => {
      const state = await serverState()
      expect(state.subjectArgReceived).toBe('hello')
    })

    await page.click('#test-obs-complete')
    await autoRetry(async () => {
      const result = await getResult('#rxjs-result')
      expect(result.done).toBe(true)
    })

    await autoRetry(async () => {
      const state = await serverState()
      expect(state.subjectArgClosed).toBe('true')
    })
  })

  // Skipped in docker — same shared-Subject cross-instance limitation.
  if (!inDocker) {
    test('rxjs: shared subject — one client errors, shared Subject dies for all', async () => {
      await navigate(`${getServerUrl()}/rxjs`)

      await page.click('#test-shared-error-one')

      await autoRetry(async () => {
        const result = await getResult('#rxjs-result')
        // A errored — transparent: kills the shared server Subject
        expect(result.a_errored).toBe(true)
        // B should also error — shared Subject is dead
        expect(result.b_errored).toBe(true)
      })
    })
  }

  // ── Shield data-flow validation ───────────────────────────────────────
  //
  // Shield generation walks `[TELEFUNC_SHIELDS]` on `Subject<T>` / `Observable<T>`,
  // producing a `next` validator that fires on the server side wherever the wire
  // receives `msg.v` from the client. Invalid values are silently dropped — the
  // server's subscription never sees them.
  test('rxjs: shield — Subject arg / Subject return / Observable arg reject invalid next values', async () => {
    await navigate(`${getServerUrl()}/rxjs`)

    await page.click('#test-shield-all')

    await autoRetry(async () => {
      const result = await getResult('#rxjs-result')
      // A: Subject as arg — client sent 'hello', 12345 (invalid), 'world'.
      expect(result.subjectArgReceived).deep.equal(['hello', 'world'])
      expect(result.serverReply).toBe('reply')
      // B: Subject as return — client sent 'foo', 999 (invalid), 'bar'.
      expect(result.subjectReturnReceived).deep.equal(['foo', 'bar'])
      // C: Observable as arg — client emitted 1, 'bad' (invalid), 2.
      expect(result.observableArgReceived).deep.equal([1, 2])
    })
  })

  // `lane.ts` tolerates no `[telefunc:rxjs]` line about a page that left: one fails the run.
  test('rxjs: subject arg — a Subject whose page leaves is errored on the server without a line in its log', async () => {
    await navigate(`${getServerUrl()}/rxjs`)
    await resetServerState()

    await page.click('#test-subject-page-leaves')
    await autoRetry(async () => {
      expect((await serverState()).pageLeavesReceived).toBe('hello')
    })

    await page.reload()
    await autoRetry(async () => {
      expect((await serverState()).pageLeavesErrored).toBe('ChannelPageLeftError')
    })
    // rxjs reports an unhandled error on a timer: the log gets it within this test, if at all.
    await sleep(500)
  })

  test('rxjs: subject — server subscribes without error handler, no crash on error', async () => {
    await navigate(`${getServerUrl()}/rxjs`)
    await resetServerState()

    await page.click('#test-subject-no-handler')

    // Client should receive the server-sent error gracefully
    await autoRetry(async () => {
      const result = await getResult('#rxjs-result')
      expect(result.error).toContain('Internal error')
    })

    // Server should have received the client-sent value (via live subscription)
    await autoRetry(async () => {
      const state = await serverState()
      expect(state.noHandlerReceived).toBe('hello-from-client')
    })

    // Confirm server is still alive — navigation closes the channel (triggering
    // onClose cleanup) and a follow-up telefunction call confirms the process
    // didn't crash.
    await navigate(`${getServerUrl()}/rxjs`)
    await page.click('#test-obs-complete')
    await autoRetry(async () => {
      const result = await getResult('#rxjs-result')
      expect(result.done).toBe(true)
    })

    // After navigation, onClose should have fired on the old channel
    await autoRetry(async () => {
      const state = await serverState()
      expect(state.noHandlerClosed).toBe('true')
    })
  })
}
