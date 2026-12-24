export { stubReplacement }

import type { ServerReplacerContext } from 'telefunc'
import type { ParticipantStubMetadata, RoomSnapshotMetadata } from '../shared/protocol.js'
import { assertIsNotBrowser } from '../utils/assertIsNotBrowser.js'
import type { StubEndpoint } from './pageRequests.js'
assertIsNotBrowser()

/** A stub's value as its response carries it: the metadata of the stub `open` opens, with
 *  the frame limit where there is one, and its channel, which ends with the response's
 *  use of it. */
function stubReplacement<M extends RoomSnapshotMetadata | ParticipantStubMetadata>(
  context: ServerReplacerContext,
  open: (endpoint: StubEndpoint & { page: string }) => M,
) {
  const { validators, page, maxFrameBytes } = context
  const end = context.createBroadcastChannel()
  const publishShield = validators.get('data')
  const presenceShield = validators.get('presence')
  const metadata = open({ end, publishShield, presenceShield, page })
  if (maxFrameBytes) metadata.maxFrameBytes = maxFrameBytes
  return {
    metadata,
    async close() {
      await end.close()
    },
    abort(abortError: { abortValue?: unknown }) {
      end.abort(abortError.abortValue)
    },
  }
}
