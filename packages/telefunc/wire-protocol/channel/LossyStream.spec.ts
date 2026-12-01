import { expect, test, vi } from 'vitest'
import { LossyStream } from './LossyStream.js'

test('the bytes waiting follow every value in and out of the mailbox, without measuring it again', () => {
  let room = 0
  let outOfCredit = false
  const handed: number[] = []
  const bytes = vi.fn((unit: number) => unit)
  const stream = new LossyStream<number>({
    path: () => ({ takes: (unit) => unit <= room, fallsBehind: () => false, wakeOnRoom: () => {} }),
    hand: (unit) => handed.push(unit),
    hold: () => {},
    letGo: () => {},
    dropReplaceable: () => {},
    outOfCredit: () => outOfCredit,
    bytes,
  })

  for (const unit of [10, 20, 30]) stream.send(unit)
  expect(stream.waitingBytes).toBe(60)
  const measured = bytes.mock.calls.length
  for (let i = 0; i < 100; i++) expect(stream.waitingBytes).toBe(60)
  expect(bytes).toHaveBeenCalledTimes(measured)

  room = 25
  stream.mayGo()
  expect(handed).toEqual([10, 20])
  expect(stream.waitingBytes).toBe(30)

  room = 0
  outOfCredit = true
  stream.send(40)
  expect(stream.waitingBytes).toBe(40)

  outOfCredit = false
  stream.send(50)
  expect(stream.waitingBytes).toBe(90)
  stream.flush()
  expect(handed).toEqual([10, 20, 40, 50])
  expect(stream.waitingBytes).toBe(0)

  stream.send(60)
  stream.dispose()
  expect(stream.waitingBytes).toBe(0)
})
