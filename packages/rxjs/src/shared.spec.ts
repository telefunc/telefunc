import { BehaviorSubject, Subject } from 'rxjs'
import type { ChannelBase } from 'telefunc'
import { describe, expect, test } from 'vitest'
import { wireProxyObservable, wireProxySubject, wireSourceSubject, type SubjectMessage } from './shared.js'

/** One end of a channel: `receive()` is the other end's message, `end()` what ends the channel. */
function channelEnd() {
  const sent: SubjectMessage[] = []
  const listeners: ((msg: SubjectMessage) => void)[] = []
  const closeListeners: ((err: Error | null) => void)[] = []
  let ended: { err: Error | null } | undefined
  const channel: Partial<ChannelBase<any, any>> = {
    get isClosed() {
      return ended !== undefined
    },
    send(msg: SubjectMessage) {
      sent.push(msg)
      return Promise.resolve()
    },
    listen(listener: (msg: SubjectMessage) => void) {
      listeners.push(listener)
      return Object.assign(() => {}, { opened: Promise.resolve() })
    },
    onClose(listener: (err: Error | null) => void) {
      if (ended) listener(ended.err)
      else closeListeners.push(listener)
      return () => {}
    },
  }
  return {
    channel: channel as ChannelBase<any, any>,
    sent,
    receive: (msg: SubjectMessage) => listeners.forEach((listener) => listener(msg)),
    end(err: Error | null) {
      ended = { err }
      closeListeners.forEach((listener) => listener(err))
    },
  }
}

test('a Subject returned to 10,000 pages one after another still reaches the next one', () => {
  const cursors = new Subject<unknown>()
  for (let i = 0; i < 10_000; i++) {
    const page = channelEnd()
    wireSourceSubject(cursors, page.channel)
    page.receive({ t: 's' })
    page.end(null)
  }
  expect(cursors.observed).toBe(false)

  const page = channelEnd()
  wireSourceSubject(cursors, page.channel)
  page.receive({ t: 's' })
  cursors.next('moved')
  expect(page.sent).toEqual([{ t: 'n', v: 'moved' }])
})

test('a page that subscribes gets the current value of a BehaviorSubject, also one it sent before', () => {
  const page = channelEnd()
  wireSourceSubject(new BehaviorSubject<unknown>('first'), page.channel)
  page.receive({ t: 's' })
  page.receive({ t: 'n', v: 'second' })
  page.receive({ t: 'u' })
  page.receive({ t: 's' })
  expect(page.sent).toEqual([
    { t: 'n', v: 'first' },
    { t: 'n', v: 'second' },
  ])
})

describe('a subscription made after the channel ended', () => {
  const error = new Error('connection lost')
  test.each([
    { how: 'completes after a close', err: null, expected: ['complete'] },
    { how: 'gets the error the channel ended with', err: error, expected: [error] },
  ])('$how', ({ err, expected }) => {
    const subjectEnd = channelEnd()
    const observableEnd = channelEnd()
    const { subject } = wireProxySubject(subjectEnd.channel)
    const { observable } = wireProxyObservable(observableEnd.channel)
    subjectEnd.end(err)
    observableEnd.end(err)

    for (const returned of [subject, observable]) {
      const events: unknown[] = []
      returned.subscribe({ error: (e) => events.push(e), complete: () => events.push('complete') })
      expect(events).toEqual(expected)
    }
  })
})
