import { rxjsExtension } from './server.js'
import { Observable, Subject, BehaviorSubject } from 'rxjs'
import { describe, expect, it } from 'vitest'

const [subjectReplacer, observableReplacer] = rxjsExtension.responseTypes
const { observable: isObservableShield, subject: isSubjectShield } = rxjsExtension.shieldTypes

// What another copy of `rxjs` makes (e.g. Next.js loading `rxjs` twice): neither is an instance of this copy's classes
const foreignObservable = { subscribe() {}, lift() {} }
const foreignSubject = { ...foreignObservable, next() {}, error() {}, complete() {}, asObservable() {} }

describe('Observable and Subject detection', () => {
  it('detects Observables and Subjects, also from another copy of rxjs', () => {
    for (const value of [new Observable(() => {}), foreignObservable]) {
      expect([subjectReplacer.detect(value), observableReplacer.detect(value)]).toEqual([false, true])
      expect([isSubjectShield(value), isObservableShield(value)]).toEqual([false, true])
    }
    for (const value of [new Subject(), new BehaviorSubject(1), foreignSubject]) {
      expect(subjectReplacer.detect(value)).toBe(true)
      expect([isSubjectShield(value), isObservableShield(value)]).toEqual([true, true])
    }
  })

  it('rejects plain objects', () => {
    for (const value of [null, {}, { subscribe() {} }]) {
      expect([subjectReplacer.detect(value), observableReplacer.detect(value)]).toEqual([false, false])
    }
  })
})
