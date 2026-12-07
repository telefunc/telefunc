import { isRxObservable, isRxSubject } from './shared.js'
import { Observable, Subject, BehaviorSubject } from 'rxjs'
import { describe, expect, it } from 'vitest'

describe('isRxObservable() / isRxSubject()', () => {
  it('matches real rxjs instances and cross-instance Observable/Subject copies', () => {
    const obs = new Observable(() => {})
    const subj = new Subject()
    const behavior = new BehaviorSubject(1)
    expect(isRxObservable(obs)).toBe(true)
    expect(isRxSubject(obs)).toBe(false)
    expect(isRxObservable(subj)).toBe(true)
    expect(isRxSubject(subj)).toBe(true)
    expect(isRxObservable(behavior)).toBe(true)
    expect(isRxSubject(behavior)).toBe(true)

    // Simulate a second bundled copy of rxjs (e.g. Next.js RSC vs SSR webpack layers)
    const foreignObs = { subscribe() {}, lift() {} }
    const foreignSubj = {
      subscribe() {},
      lift() {},
      next() {},
      error() {},
      complete() {},
      asObservable() {},
      _subscribe() {},
    }
    expect(isRxObservable(foreignObs)).toBe(true)
    expect(isRxSubject(foreignObs)).toBe(false)
    expect(isRxObservable(foreignSubj)).toBe(true)
    expect(isRxSubject(foreignSubj)).toBe(true)
  })

  it('rejects plain objects and non-observables', () => {
    expect(isRxObservable(null)).toBe(false)
    expect(isRxObservable({ subscribe() {} })).toBe(false)
    expect(isRxSubject({ subscribe() {}, lift() {}, next() {} })).toBe(false)
  })
})
