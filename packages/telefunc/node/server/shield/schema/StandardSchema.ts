export type { StandardSchemaV1, ShieldArg, SchemaFor, SchemaOptions, SchemaValue }
export type { InferInputs, InferOutput, InferOutputs }

/** The part of the Standard Schema spec that Telefunc uses, see https://standardschema.dev */
interface StandardSchemaV1<Input = unknown, Output = Input> {
  readonly '~standard': StandardSchemaV1.Props<Input, Output>
}
declare namespace StandardSchemaV1 {
  interface Props<Input = unknown, Output = Input> {
    readonly version: 1
    readonly vendor: string
    readonly validate: (value: unknown) => Result<Output> | Promise<Result<Output>>
    readonly types?: Types<Input, Output> | undefined
  }
  type Result<Output> = SuccessResult<Output> | FailureResult
  interface SuccessResult<Output> {
    readonly value: Output
    readonly issues?: undefined
  }
  interface FailureResult {
    readonly issues: ReadonlyArray<Issue>
  }
  interface Issue {
    readonly message: string
    readonly path?: ReadonlyArray<PropertyKey | PathSegment> | undefined
  }
  interface PathSegment {
    readonly key: PropertyKey
  }
  interface Types<Input = unknown, Output = Input> {
    readonly input: Input
    readonly output: Output
  }
}

/** A schema, or a plain `{ field: schema }` object whose values are schemas or such objects. */
type ShieldArg = StandardSchemaV1 | FieldMap
// The wire format only carries string fields
type FieldMap = { readonly [field: string]: ShieldArg; readonly [field: symbol]: never }

type SchemaFor<T> = StandardSchemaV1<T, NoInfer<T>> | (FieldMap & { readonly [K in keyof T]: SchemaFor<T[K]> })

type SchemaOptions<Shape, S> = Shape & S & Record<Exclude<keyof S, keyof Shape>, never>
// Only an inferred field map makes keys accepting undefined optional.
type SchemaValue<T, S> = S extends FieldMap ? InferOutput<S> : T

type Infer<Arg, Side extends 'input' | 'output'> = Arg extends StandardSchemaV1
  ? NonNullable<Arg['~standard']['types']>[Side]
  : Arg extends FieldMap
    ? OptionalUndefined<{ -readonly [Field in keyof Arg]: Infer<Arg[Field], Side> }>
    : never
type InferOutput<Arg> = Infer<Arg, 'output'>

/** The parameters a caller passes: trailing ones whose schema accepts `undefined` are optional. */
type InferInputs<Args extends readonly ShieldArg[]> = TrailingOptional<{
  -readonly [I in keyof Args]: Infer<Args[I], 'input'>
}>
/** The parameters the telefunction receives: what the schemas parsed. */
type InferOutputs<Args extends readonly ShieldArg[]> = { -readonly [I in keyof Args]: InferOutput<Args[I]> }

type Simplify<T> = { [K in keyof T]: T[K] } & {}
type UndefinedKeys<T> = { [K in keyof T]-?: undefined extends T[K] ? K : never }[keyof T]
// A field whose type accepts `undefined` may be omitted
type OptionalUndefined<T, Keys extends keyof T = UndefinedKeys<T>> = Simplify<Omit<T, Keys> & { [K in Keys]?: T[K] }>
type AllAcceptUndefined<T extends readonly unknown[]> = { [K in keyof T]: undefined } extends T ? true : false
type TrailingOptional<T extends readonly unknown[], Leading extends unknown[] = []> = T extends readonly [
  infer Head,
  ...infer Rest,
]
  ? AllAcceptUndefined<T> extends true
    ? [...Leading, ...Partial<T>]
    : TrailingOptional<Rest, [...Leading, Head]>
  : [...Leading, ...T]
