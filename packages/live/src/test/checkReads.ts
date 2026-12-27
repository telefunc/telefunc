import { expect } from 'vitest'
import type { Live } from '../index.js'
import { sendLive, settled } from './liveRead.js'

/** Runs each of `reads`, which reads the todos of list 1, in a telefunction call of its own, and checks its result, then
 *  that `insert()`ing a todo of list 2 leaves it fresh and one of list 1 makes it stale. */
export async function checkReads(
  reads: Record<string, [read: () => Promise<Live<unknown>>, result: unknown]>,
  insert: (id: number, listId: number) => PromiseLike<unknown>,
): Promise<void> {
  const live = await Promise.all(
    Object.entries(reads).map(async ([name, [read, result]]) => ({ name, result, ...(await sendLive(read)) })),
  )
  const staleReads = () => live.filter(({ stale }) => stale() > 0).map(({ name }) => name)
  for (const { name, sent, result } of live) expect(sent, name).toEqual(result)
  await insert(3, 2)
  await settled()
  expect(staleReads()).toEqual([])
  await insert(4, 1)
  await expect.poll(staleReads, { timeout: 10_000 }).toEqual(Object.keys(reads))
}
