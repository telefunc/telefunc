export { FileDownload }
export { BlobDownload }
export { isFileDownload }
export { isBlobDownload }

import { LazyBlob, LazyFile } from '../../LazyFile.js'
import type { StreamSource, FileDownloadMetadata, BlobDownloadMetadata, DownloadProgress } from '../../types.js'
import { isObject } from '../../../../utils/isObject.js'
import { assertUsage } from '../../../../utils/assert.js'
import { randomUuid } from '../../../../utils/randomUuid.js'

const FILE_DOWNLOAD_BRAND = Symbol.for('telefunc.client.FileDownload')
const BLOB_DOWNLOAD_BRAND = Symbol.for('telefunc.client.BlobDownload')

function isFileDownload(value: unknown): value is FileDownload {
  return isObject(value) && value[FILE_DOWNLOAD_BRAND] === true
}

function isBlobDownload(value: unknown): value is BlobDownload {
  return isObject(value) && value[BLOB_DOWNLOAD_BRAND] === true
}

/** File-shaped streaming download. Inherits Blob/File methods (`stream`/`arrayBuffer`/
 *  `text`/`slice`) from `LazyFile`; overrides `bytes` to use the StreamSource's built-in
 *  onChunk hook for progress + cancel detection. */
class FileDownload extends LazyFile {
  readonly [FILE_DOWNLOAD_BRAND] = true
  private readonly core: DownloadCore

  constructor(metadata: FileDownloadMetadata, source: StreamSource) {
    super(metadata.size ?? 0, metadata.type, metadata.name, metadata.lastModified, source.stream)
    this.core = new DownloadCore(source, metadata.size, this.name, this.type, {
      take: () => this.markConsumed(),
      giveBack: () => this.markUnconsumed(),
    })
  }

  get loaded(): number {
    return this.core.loaded
  }
  onProgress(cb: DownloadProgress): void {
    this.core.onProgress(cb)
  }
  cancel(): void {
    this.core.cancel()
  }
  override stream(): ReadableStream<Uint8Array<ArrayBuffer>> {
    return this.core.stream()
  }
  /** Saves to user's filesystem. `opts.mode` selects the path:
   *  - `'picker'` — opens [`showSaveFilePicker`](https://developer.mozilla.org/en-US/docs/Web/API/Window/showSaveFilePicker)
   *    so the user chooses the location (throws if not supported).
   *  - `'memory'` — buffers in RAM, then triggers a native browser download (Downloads folder).
   *  - `'opfs'` — streams via browser-private storage, then triggers a native download (for
   *    huge files where memory buffering isn't viable).
   *
   *  Default: `'picker'` if `showSaveFilePicker` is available, else `'memory'`. */
  saveToDisk(opts?: { mode?: 'picker' | 'memory' | 'opfs' }): Promise<File> {
    return this.core.saveToDisk(opts)
  }
  /** Streams into OPFS (browser-private), returns a disk-backed `File` for `URL.createObjectURL` etc. */
  saveToOpfs(path?: string): Promise<File> {
    return this.core.saveToOpfs(path)
  }
  /** Buffers all bytes into memory, returns a real `File`. */
  async saveToMemory(): Promise<File> {
    const buf = await this.bytes()
    return new File([buf.buffer], this.name, { type: this.type, lastModified: this.lastModified })
  }
}

/** Blob-shaped streaming download. Same shape as FileDownload minus name/lastModified. */
class BlobDownload extends LazyBlob {
  readonly [BLOB_DOWNLOAD_BRAND] = true
  private readonly core: DownloadCore

  constructor(metadata: BlobDownloadMetadata, source: StreamSource) {
    super(metadata.size ?? 0, metadata.type, source.stream)
    this.core = new DownloadCore(source, metadata.size, '', this.type, {
      take: () => this.markConsumed(),
      giveBack: () => this.markUnconsumed(),
    })
  }

  get loaded(): number {
    return this.core.loaded
  }
  onProgress(cb: DownloadProgress): void {
    this.core.onProgress(cb)
  }
  cancel(): void {
    this.core.cancel()
  }
  override stream(): ReadableStream<Uint8Array<ArrayBuffer>> {
    return this.core.stream()
  }
  /** Saves to user's filesystem. `opts.mode` selects the path:
   *  - `'picker'` — opens [`showSaveFilePicker`](https://developer.mozilla.org/en-US/docs/Web/API/Window/showSaveFilePicker)
   *    so the user chooses the location (throws if not supported).
   *  - `'memory'` — buffers in RAM, then triggers a native browser download (Downloads folder).
   *  - `'opfs'` — streams via browser-private storage, then triggers a native download (for
   *    huge files where memory buffering isn't viable).
   *
   *  Default: `'picker'` if `showSaveFilePicker` is available, else `'memory'`. */
  saveToDisk(opts?: { mode?: 'picker' | 'memory' | 'opfs' }): Promise<File> {
    return this.core.saveToDisk(opts)
  }
  /** Streams into OPFS (browser-private), returns a disk-backed `File` for `URL.createObjectURL` etc. */
  saveToOpfs(path?: string): Promise<File> {
    return this.core.saveToOpfs(path)
  }
  /** Buffers all bytes into memory, returns a real `Blob`. */
  async saveToMemory(): Promise<Blob> {
    const buf = await this.bytes()
    return new Blob([buf.buffer], { type: this.type })
  }
}

// ─── Shared download semantics ─────────────────────────────────────────────────────

/** The download's one read: taken as a read starts, given back where it set up nothing to read into. */
type Consumption = { take: () => void; giveBack: () => void }

/** Holds the state, source, and methods shared by FileDownload and BlobDownload —
 *  everything except `saveToMemory` (return type differs) and the brand. */
class DownloadCore {
  loaded = 0
  private readonly total: number | undefined
  private readonly callbacks: DownloadProgress[] = []
  private readonly source: StreamSource
  private readonly name: string
  private readonly type: string
  private readonly consumption: Consumption

  constructor(source: StreamSource, total: number | undefined, name: string, type: string, consumption: Consumption) {
    this.source = source
    this.name = name
    this.type = type
    this.consumption = consumption
    this.total = total
  }

  onProgress(cb: DownloadProgress): void {
    this.callbacks.push(cb)
    if (this.loaded > 0) cb(this.loaded, this.total)
  }

  private readonly onChunk = (size: number): void => {
    this.loaded += size
    for (const cb of this.callbacks) cb(this.loaded, this.total)
  }

  cancel(): void {
    const cancel = this.source.cancelImmediately ?? this.source.cancel
    void cancel()
  }

  /** Returns the underlying source's instrumented stream — fires progress + errors on
   *  cancel/truncation. Inherited `bytes`/`text`/`arrayBuffer` flow through this. */
  stream(): ReadableStream<Uint8Array<ArrayBuffer>> {
    this.consumption.take()
    return this.source.stream({ expectedSize: this.total, onChunk: this.onChunk })
  }

  async saveToDisk(opts: { mode?: 'picker' | 'memory' | 'opfs' } = {}): Promise<File> {
    const showPicker = getShowSaveFilePicker()
    const mode = opts.mode ?? (showPicker ? 'picker' : 'memory')
    if (mode === 'picker') {
      assertUsage(showPicker, 'saveToDisk({ mode: "picker" }) requires window.showSaveFilePicker')
      this.consumption.take()
      return this.pipeAndGetFile(() => openPickerHandle(showPicker, this.name, this.type))
    }
    this.consumption.take()
    if (mode === 'opfs') {
      return this.streamToOpfsThenTrigger()
    }
    const bytes = await this.source.bytes({ expectedSize: this.total, onChunk: this.onChunk })
    const file = new File([bytes.buffer], this.name, { type: this.type })
    triggerDownload(file, this.name)
    return file
  }

  async saveToOpfs(path?: string): Promise<File> {
    this.consumption.take()
    const finalPath = path ?? `__telefunc_opfs/${randomUuid()}${this.name ? `-${this.name}` : ''}`
    return this.pipeAndGetFile(() => openOpfsHandle(finalPath))
  }

  /** Pipes the source's instrumented stream to the writable of the file handle `openHandle` gives, returns the
   *  resulting disk-backed `File`. Where no writable comes, as when the user dismisses the picker, the read is given
   *  back. `pipeTo` auto-aborts the writable if the source errors (consumer-cancel mid-flight or size mismatch — the
   *  source's `stream(opts)` errors the stream) so no partial file is left on disk. */
  private async pipeAndGetFile(openHandle: () => Promise<FileSystemFileHandle>): Promise<File> {
    let handle: FileSystemFileHandle
    let writable: FileSystemWritableFileStream
    try {
      handle = await openHandle()
      writable = await handle.createWritable()
    } catch (err) {
      this.consumption.giveBack()
      throw err
    }
    await this.source.stream({ expectedSize: this.total, onChunk: this.onChunk }).pipeTo(writable)
    return handle.getFile()
  }

  /** Streams `source` into a temp OPFS file, triggers a native browser download via blob URL,
   *  schedules per-temp cleanup. Cross-browser fallback when `showSaveFilePicker` isn't
   *  available. Returns the OPFS-backed `File` (valid until the cleanup timer fires —
   *  enough for the browser to consume the blob URL).
   *
   *  Cleanup is per-temp only (no directory-wide wipe) — multiple tabs may have in-flight
   *  downloads under the same `TEMP_DIR`, and a wipe would yank the rug from a sibling tab.
   *  Cost: a tab crash before the timer fires leaks one OPFS file until storage-quota
   *  eviction. The leak is browser-private and bounded. */
  private async streamToOpfsThenTrigger(): Promise<File> {
    const filename = this.name
    const tempName = `${randomUuid()}-${filename || 'download'}`
    let file: File
    try {
      file = await this.pipeAndGetFile(() => openOpfsHandle(`${TEMP_DIR}/${tempName}`))
    } catch (err) {
      // Pipe failed (cancel/truncate/source error) — getFileHandle already created an empty
      // entry on disk; remove it so we don't leak. Fire-and-forget; the original error wins.
      void removeOpfsTemp(tempName)
      throw err
    }
    triggerDownload(file, filename)
    // Per-temp cleanup after the browser has had time to consume the blob URL — see file
    // header for the multi-tab safety rationale (no directory-wide wipe).
    setTimeout(() => void removeOpfsTemp(tempName), TEMP_RETENTION_MS)
    return file
  }
}

// ─── File-handle helpers ───────────────────────────────────────────────────────────

async function openOpfsHandle(path: string): Promise<FileSystemFileHandle> {
  const root = await navigator.storage.getDirectory()
  const segments = path.split('/').filter(Boolean)
  const filename = segments.pop()
  assertUsage(filename, `saveToOpfs(path): path must end in a file name (got '${path}')`)
  let dir: FileSystemDirectoryHandle = root
  for (const seg of segments) {
    dir = await dir.getDirectoryHandle(seg, { create: true })
  }
  return dir.getFileHandle(filename, { create: true })
}

type ShowSaveFilePicker = (opts?: {
  suggestedName?: string
  types?: Array<{ description?: string; accept: Record<string, string[]> }>
}) => Promise<FileSystemFileHandle>

function getShowSaveFilePicker(): ShowSaveFilePicker | undefined {
  return (window as Window & { showSaveFilePicker?: ShowSaveFilePicker }).showSaveFilePicker
}

async function openPickerHandle(
  showPicker: ShowSaveFilePicker,
  suggestedName: string,
  type: string,
): Promise<FileSystemFileHandle> {
  return showPicker({
    suggestedName,
    ...(type ? { types: [{ accept: { [type]: [] } }] } : {}),
  })
}

// ─── Pipe + cross-browser download trigger ─────────────────────────────────────────

const TEMP_DIR = '__telefunc_temp'
const TEMP_RETENTION_MS = 60_000

function triggerDownload(file: File, filename: string): void {
  const url = URL.createObjectURL(file)
  const a = document.createElement('a')
  a.href = url
  a.download = filename
  a.click()
  setTimeout(() => URL.revokeObjectURL(url), TEMP_RETENTION_MS)
}

async function removeOpfsTemp(tempName: string): Promise<void> {
  try {
    const root = await navigator.storage.getDirectory()
    const dir = await root.getDirectoryHandle(TEMP_DIR)
    await dir.removeEntry(tempName)
  } catch {
    // Best-effort cleanup.
  }
}
