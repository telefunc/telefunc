import '@telefunc/rxjs/server'
import { Observable, Subject } from 'rxjs'
import { shield, ShieldValidationError } from 'telefunc'
import { expect, it } from 'vitest'

it('registers shield.type.subject for manual shields', async () => {
  const onFollow = shield(shield.type.subject, async (subject) => subject)
  const subject = new Subject<number>()
  expect(await onFollow(subject)).toBe(subject)
  // @ts-expect-error An Observable isn't a Subject.
  await expect(onFollow(new Observable())).rejects.toThrow(ShieldValidationError)
})
