export { schema, string, number, trimmed, priority, optionalNumber, delayedString }

import type { StandardSchemaV1 } from './standardSchema.js'

/** A Standard Schema V1, as Zod, Valibot or ArkType make one. */
function schema<Input, Output = Input>(
  validate: (value: unknown) => StandardSchemaV1.Result<Output> | Promise<StandardSchemaV1.Result<Output>>,
): StandardSchemaV1<Input, Output> {
  return { '~standard': { version: 1, vendor: 'telefunc-test', validate } }
}

const string = schema<string>((value) =>
  typeof value === 'string' ? { value } : { issues: [{ message: 'Expected a string' }] },
)
const number = schema<number>((value) =>
  typeof value === 'number' ? { value } : { issues: [{ message: 'Expected a number' }] },
)
const optionalNumber = schema<number | undefined>((value) =>
  value === undefined || typeof value === 'number' ? { value } : { issues: [{ message: 'Expected a number' }] },
)
// Like `z.string().trim()`
const trimmed = schema<string>((value) =>
  typeof value === 'string' ? { value: value.trim() } : { issues: [{ message: 'Expected a string' }] },
)
// Like `z.enum(['low', 'high']).default('low')`
const priority = schema<'low' | 'high' | undefined, 'low' | 'high'>((value) => {
  if (value === undefined) return { value: 'low' }
  if (value === 'low' || value === 'high') return { value }
  return { issues: [{ message: 'Expected low or high' }] }
})
// Like `z.string().refine(async (s) => ...)`: it answers after the current task
const delayedString = schema<string>(async (value) => {
  await new Promise((resolve) => setTimeout(resolve, 1))
  return typeof value === 'string' ? { value } : { issues: [{ message: 'Expected a string' }] }
})
