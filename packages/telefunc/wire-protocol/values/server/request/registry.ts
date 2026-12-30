export { createRequestReviver }
export type { RequestType }

import type { Reviver } from '@brillout/json-serializer/parse'
import { fileReviver } from './file.js'
import { blobReviver } from './blob.js'
import { functionReviver } from './function.js'
import { readableStreamReviver } from './readableStream.js'
import type { ServerReviverContext, ReviverType, TypeContract } from '../../types.js'
import { assertIsNotBrowser } from '../../../../utils/assertIsNotBrowser.js'
import { isObject } from '../../../../utils/isObject.js'
import { parsePeerText } from '../../../wire/peerText.js'
import { assertProtocol } from '../../../wire/protocolViolation.js'
assertIsNotBrowser()

/** File before Blob — File extends Blob, so must be checked first. */
const serverRequestTypes = [fileReviver, blobReviver, readableStreamReviver, functionReviver]

type RequestType = ReviverType<TypeContract, ServerReviverContext>
type ReviveArgument = (type: RequestType, metadata: Record<string, unknown>) => unknown

function createRequestReviver(extensionTypes: RequestType[], reviveArgument: ReviveArgument): Reviver {
  const types: RequestType[] = [...serverRequestTypes, ...extensionTypes]
  return (_path, value) => {
    const type = types.find(({ prefix }) => value.startsWith(prefix))
    if (!type) return undefined
    // Without this reviver: a value inside the metadata is only text
    const metadata = parsePeerText(value.slice(type.prefix.length))
    assertProtocol(isObject(metadata), `${type.prefix} metadata is not an object`)
    const replacement = reviveArgument(type, metadata)
    return { replacement, resolved: true }
  }
}
