export type {
  // ===== Base types =====
  TypeContract,
  ReplacerType,
  StreamingReplacerType,
  ReviverType,
  StreamingProducer,
  // ===== Contexts =====
  ClientReviverContext,
  ServerReviverContext,
  ClientReplacerContext,
  ServerReplacerContext,
  StreamSource,
  StreamReadOptions,
  // ===== Supporting =====
  StreamingMetadata,
  StreamingValueServer,
  // ===== Concrete contracts =====
  AsyncGeneratorContract,
  ReadableStreamContract,
  ReadableStreamRequestContract,
  PromiseContract,
  FileRequestContract,
  BlobRequestContract,
  FileResponseContract,
  BlobResponseContract,
  FileDownloadResponseContract,
  BlobDownloadResponseContract,
  FileMetadata,
  BlobMetadata,
  FileResponseMetadata,
  BlobResponseMetadata,
  FileDownloadMetadata,
  BlobDownloadMetadata,
  ChannelContract,
  BroadcastContract,
  FunctionContract,
  FileDownload,
  BlobDownload,
  DownloadProgress,
}

import type { ServerChannel } from '../channel/server/ServerChannel.js'
import type { ServerBroadcast } from '../channel/server/ServerBroadcast.js'
import type { ServerBroadcastEnd } from '../channel/server/ServerBroadcastEnd.js'
import type { ClientChannel } from '../channel/client/ClientChannel.js'
import type { ClientBroadcast } from '../channel/client/ClientBroadcast.js'
import type { AbortError } from '../../shared/Abort.js'
import type { ShieldValidatorCtx, ShieldValidators } from '../../node/server/shield.js'
import type { FileDownload, BlobDownload } from './client/response/DownloadClasses.js'
import type { PendingValue } from './client/response/PendingValue.js'

// ===== Base types =====

/** Contract tying replacer and reviver for one serializable type. */
type TypeContract<V = unknown, R = unknown, M extends Record<string, unknown> = Record<string, unknown>> = {
  value: V
  result: R
  metadata: M
}

/** Replacer: detect a value during serialization and replace it with prefix+metadata on the wire.
 *  `replace` is the primary verb of the Replacer API — it runs once per serialized value and may
 *  perform side effects (register channels, install listeners, wire lifecycle). The returned
 *  `metadata` is what crosses the wire; `abort` runs when the carrier message is aborted, and on the page
 *  `close` runs once the value it sent is let go.
 *
 *  Duplicated references run `replace` once and revive as one client object (see
 *  createStreamingReplacer), so metadata must identify the value uniquely within the
 *  payload: mint a fresh id per `replace` call, the way every built-in does. */
type ReplacerType<C extends TypeContract = TypeContract, Context = unknown> = {
  prefix: string
  /** Whether a function the response holds may return the value too. No shield checks what the page sends through such a
   *  value, so it must take nothing from the page. */
  inAnswers?: true
  detect(value: unknown): value is C['value']
  replace(
    value: C['value'],
    context: Context,
  ): { metadata: C['metadata']; close: () => Promise<void> | void; abort: (abortError: AbortError) => void }
}

/** Streaming replacer: replacer + producer factory for chunk-based streaming. */
type StreamingReplacerType<C extends TypeContract = TypeContract, Context = unknown> = ReplacerType<C, Context> & {
  createProducer(value: C['value']): StreamingProducer
}

/** Reviver: reconstruct a live value from prefix+metadata during deserialization.
 *  `revive` is the primary verb of the Reviver API — it runs once per deserialized value and may
 *  perform side effects (create channels, start readers, attach validators). Mirrors `replace`
 *  on the Replacer side.
 *
 *  Duplicated references (equal wire strings) run `revive` once and resolve to the object the
 *  first occurrence revived — server-side `===` holds on the client (see createStreamingReviver). */
type ReviverType<C extends TypeContract = TypeContract, Context = unknown> = {
  prefix: string
  revive(
    metadata: C['metadata'],
    context: Context,
  ): {
    value: C['result']
    /** Gives the app `value` itself, not a wrapper around it, for a library that compares its objects with `===`.
     *  `close` runs once the app dropped `value`: `close` and `abort` must never hold it, and a channel's listeners
     *  only while the app uses it. */
    unwrapped?: true
    close: () => Promise<void> | void
    abort: (abortError: AbortError) => void
    /** Takes what runs once nothing is left for `close` to do. */
    onEnd?: (callback: () => void) => void
  }
}

// ===== Producer =====

type StreamingProducer = {
  next(): Promise<IteratorResult<Uint8Array<ArrayBuffer>, unknown>>
  cancel(reason?: unknown): void
}

type StreamingValueServer = {
  producer: StreamingProducer
  index: number
  eager: boolean
}

// ===== Contexts =====

type StreamCancelBehavior = 'error' | 'close'

type StreamReadOptions = {
  expectedSize?: number
  onChunk?: (chunkSize: number) => void
  /** How source-side `cancel()` should surface to the current consumer.
   *  - `'error'` (default): interrupted delivery rejects / errors instead of looking like EOF.
   *  - `'close'`: treat source cancellation as graceful end-of-stream / partial-buffer completion. */
  cancelBehavior?: StreamCancelBehavior
}

type StreamSource = {
  readNextChunk: () => Promise<Uint8Array<ArrayBuffer> | null>
  /** Buffers all chunks into a single Uint8Array. By default throws on cancel
   *  mid-stream or on `expectedSize` mismatch. */
  bytes: (opts?: StreamReadOptions) => Promise<Uint8Array<ArrayBuffer>>
  /** WHATWG `ReadableStream` view over `readNextChunk`. `cancel()` on the stream
   *  propagates upstream. With `opts.onChunk`, fires per chunk; with `opts.expectedSize`,
   *  errors the stream on truncation. Source-side cancellation defaults to an error,
   *  but callers can opt into graceful close with `cancelBehavior: 'close'`. */
  stream: (opts?: StreamReadOptions) => ReadableStream<Uint8Array<ArrayBuffer>>
  cancel: () => void
  abort: (abortError: AbortError) => void
}

/** Context for all client-side response revivers (streaming + placeholder). */
type ClientReviverContext = {
  createChannel<ClientToServer = unknown, ServerToClient = unknown>(opts: {
    channelId: string
    ack?: boolean
    maxFrameBytes?: number
    parseAnswer?: (text: string) => unknown
  }): ClientChannel<ClientToServer, ServerToClient>
  createBroadcastChannel<T = unknown, Publish = T>(opts: BroadcastContract['metadata']): ClientBroadcast<T, Publish>
  receiveStream(metadata: StreamingMetadata): StreamSource
  /** Gives a derived value its owner's explicit-close lifetime without changing its identity. */
  shareLifecycle(child: object, owner: object): void
  /** Calls the telefunction again with the arguments as the call sent them, and its call options except `signal`: it
   *  gets the one passed. */
  callAgain: (opts?: { signal?: AbortSignal }) => Promise<unknown>
  /** Revives what a function of the response answers (`answerCall()`). A value in it calls the function again with
   *  `callAgain`. Aborting `signal` fails the call, or ends what it returned. */
  reviveAnswer(
    answer: Promise<string>,
    call: { callAgain: ClientReviverContext['callAgain']; signal: AbortSignal | undefined },
  ): Promise<unknown>
}

/** Context for all server-side request revivers (File/Blob + Function + ReadableStream). */
type ServerReviverContext = {
  /** Registers a file of the call's body. */
  registerFile(index: number, size: number): () => ReadableStream<Uint8Array<ArrayBuffer>>
  createChannel<ClientToServer = unknown, ServerToClient = unknown>(opts: {
    id: string
    ack?: boolean
  }): ServerChannel<ClientToServer, ServerToClient>
  receiveStream(metadata: { channelId: string }): StreamSource
  /** Shield validators for the value being revived, keyed by the name declared in `[TELEFUNC_SHIELDS]`.
   *  Populated per-value based on the telefunction's argument shield metadata. Revivers pick the names
   *  relevant to their data flow and call them inline at the point where client data enters. */
  validators: ShieldValidators
}

/** Context for all server-side response replacers (streaming + placeholder). */
type ServerReplacerContext = {
  createChannel<ClientToServer = unknown, ServerToClient = unknown>(opts?: {
    ack?: boolean
  }): ServerChannel<ClientToServer, ServerToClient>
  /** Registers a channel with the response lifecycle: the response carries it, with its shield validators, once
   *  serialized. */
  registerChannel(channel: ServerChannel<any, any>): void
  /** Makes a page's call of a function the response holds, and serializes its answer, with the values of `inAnswers`
   *  types in it. */
  answerCall(call: () => unknown): Promise<string>
  /** Creates and registers the server end of a page's `ClientBroadcast`. */
  createBroadcastChannel(): ServerBroadcastEnd
  sendStream(
    createProducer: () => StreamingProducer,
    options?: { eager: true },
  ): {
    metadata: StreamingMetadata
    close: () => Promise<void> | void
    abort: (abortError: AbortError) => void
  }
  /** Shield validators for the value being serialized, keyed by the name declared in `[TELEFUNC_SHIELDS]`.
   *  Replacers pick the names relevant to their data flow. Each returns `true` on success or an error
   *  string — call sites decide the action (throw, drop, ...). */
  validators: ShieldValidators
  /** What the log says of data that `validators` or a user's `shield()` refuses. */
  shieldCtx: ShieldValidatorCtx
  /** One store per response, shared by every replacer in it; `init` runs
   *  on the first call for `key`. */
  responseState<T>(key: symbol, init: () => T): T
  /** The page the response goes to: the session its client names in every call, one per
   *  tab and `telefuncUrl`. A request that names no session is a page of its own.
   *  Opaque: compare it, and nothing else. */
  readonly page: string
  /** The largest message frame the server accepts from the page: `config.maxPayloadSize`, or the runtime's limit where
   *  it is less. A channel's metadata tells the page. */
  maxFrameBytes: number
  /** Whether the value is the one the telefunction returned, not a value inside it. */
  readonly isRoot: boolean
}

/** Context for all client-side request replacers (File/Blob + Function + ReadableStream). */
type ClientReplacerContext = {
  registerFile(body: Blob): number
  createChannel<ClientToServer = unknown, ServerToClient = unknown>(opts?: {
    ack?: boolean
  }): ClientChannel<ClientToServer, ServerToClient>
  sendStream(createProducer: () => StreamingProducer): {
    metadata: { channelId: string }
    close: () => Promise<void> | void
    abort: (abortError: AbortError) => void
  }
}

// ===== Metadata =====

type StreamingMetadata = { channelId: string; __index?: never } | { __index: number; channelId?: never }

/** Request-direction (client→server): bytes are framed back-to-back in the request body,
 *  so the reader needs an explicit `index` and `size` to know where this file starts and ends. */
type FileMetadata = { index: number; name: string; size: number; type: string; lastModified: number }
type BlobMetadata = { index: number; size: number; type: string }

type FileResponseMetadata = StreamingMetadata & {
  name: string
  type: string
  lastModified: number
  size?: number
}
type BlobResponseMetadata = StreamingMetadata & {
  type: string
  size?: number
}

type FileDownloadMetadata = FileResponseMetadata
type BlobDownloadMetadata = BlobResponseMetadata

// ===== Concrete contracts =====

type AsyncGeneratorContract = TypeContract<AsyncGenerator<unknown>, AsyncGenerator<unknown>, StreamingMetadata>
type ReadableStreamContract = TypeContract<
  ReadableStream<Uint8Array<ArrayBuffer>>,
  ReadableStream<Uint8Array<ArrayBuffer>>,
  StreamingMetadata
>
type ReadableStreamRequestContract = TypeContract<
  ReadableStream<Uint8Array<ArrayBuffer>>,
  ReadableStream<Uint8Array<ArrayBuffer>>,
  { channelId: string }
>
/** `call`: the promise of a call, which may resolve to an async generator. */
type PromiseContract = TypeContract<Promise<unknown>, Promise<unknown>, StreamingMetadata & { call?: true }>
type FileRequestContract = TypeContract<File, File, FileMetadata>
type BlobRequestContract = TypeContract<Blob, Blob, BlobMetadata>
type FileResponseContract = TypeContract<File, PendingValue<File>, FileResponseMetadata>
type BlobResponseContract = TypeContract<Blob, PendingValue<Blob>, BlobResponseMetadata>

type FileDownloadResponseContract = TypeContract<FileDownload, FileDownload, FileDownloadMetadata>
type BlobDownloadResponseContract = TypeContract<BlobDownload, BlobDownload, BlobDownloadMetadata>

type DownloadProgress = (loaded: number, total: number | undefined) => void

type ChannelContract = TypeContract<
  ServerChannel,
  ClientChannel,
  { channelId: string; ack?: true; maxFrameBytes?: number }
>

type BroadcastContract = TypeContract<
  ServerBroadcast,
  ClientBroadcast,
  { channelId: string; key: string; maxFrameBytes?: number }
>

type FunctionContract = TypeContract<
  (...args: readonly unknown[]) => unknown,
  (...args: readonly unknown[]) => Promise<unknown>,
  { channelId: string; maxFrameBytes?: number }
>
