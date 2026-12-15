export { responseTypes }
export { InlineStreamReader } from './response/InlineStreamReader.js'
export { FrameDemuxer } from './response/FrameDemuxer.js'

import { asyncGeneratorReviver } from './response/asyncGenerator.js'
import { readableStreamReviver } from './response/readableStream.js'
import { fileReviver } from './response/file.js'
import { blobReviver } from './response/blob.js'
import { fileDownloadReviver } from './response/fileDownload.js'
import { blobDownloadReviver } from './response/blobDownload.js'
import { promiseReviver } from './response/promise.js'

/** The code of the streams, files and promises a response carries, which the client loads with the first response
 *  that carries one. */
const responseTypes = [
  asyncGeneratorReviver,
  readableStreamReviver,
  fileReviver,
  blobReviver,
  fileDownloadReviver,
  blobDownloadReviver,
  promiseReviver,
]
