export { responseTypes }
export { InlineStreamReader } from '../response/InlineStreamReader.js'
export { FrameDemuxer } from '../response/FrameDemuxer.js'

import { asyncGeneratorReviver } from '../response/asyncGenerator.js'
import { readableStreamReviver } from '../response/readableStream.js'
import { fileReviver } from '../response/file.js'
import { blobReviver } from '../response/blob.js'
import { fileDownloadReviver } from '../response/fileDownload.js'
import { blobDownloadReviver } from '../response/blobDownload.js'
import { promiseReviver } from '../response/promise.js'

/** The revivers of the streams, files and promises a response carries. */
const responseTypes = [
  asyncGeneratorReviver,
  readableStreamReviver,
  fileReviver,
  blobReviver,
  fileDownloadReviver,
  blobDownloadReviver,
  promiseReviver,
]
