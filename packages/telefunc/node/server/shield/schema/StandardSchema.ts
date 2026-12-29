export type { StandardSchemaV1, ShieldArg, InferInputs, InferOutput, InferOutputs, OptionalUndefined }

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
  type InferInput<Schema extends StandardSchemaV1> = NonNullable<Schema['~standard']['types']>['input']
  type InferOutput<Schema extends StandardSchemaV1> = NonNullable<Schema['~standard']['types']>['output']
}

/** A schema, or a plain `{ field: schema }` object whose values are schemas or such objects. */
type ShieldArg = StandardSchemaV1 | FieldMap
// The wire format only carries string fields
type FieldMap = { readonly [field: string]: ShieldArg; readonly [field: symbol]: never }

type InferInput<Arg> = Arg extends StandardSchemaV1
  ? StandardSchemaV1.InferInput<Arg>
  : Arg extends FieldMap
    ? OptionalUndefined<{ -readonly [Field in keyof Arg]: InferInput<Arg[Field]> }>
    : never
type InferOutput<Arg> = Arg extends StandardSchemaV1
  ? StandardSchemaV1.InferOutput<Arg>
  : Arg extends FieldMap
    ? OptionalUndefined<{ -readonly [Field in keyof Arg]: InferOutput<Arg[Field]> }>
    : never

/** The parameters a caller passes: trailing ones whose schema accepts `undefined` are optional. */
type InferInputs<Args extends readonly ShieldArg[]> = TrailingOptional<{
  -readonly [I in keyof Args]: InferInput<Args[I]>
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
