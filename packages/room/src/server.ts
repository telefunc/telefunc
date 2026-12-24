// Room's server entry: Telefunc imports it in every .telefunc file and
// when a Cloudflare Worker starts.
import { config, type ReplacerType, type ServerReplacerContext, type TypeContract } from 'telefunc'
import { OpeningRoom } from './server/OpeningRoom.js'
import { loadedRoomServer, type RoomServer } from './server/load.js'
import {
  SERIALIZER_PREFIX_ROOM,
  SERIALIZER_PREFIX_ROOM_PARTICIPANT,
  SERIALIZER_PREFIX_ROOM_REMOTE,
} from './shared/constants.js'
import './cloudflare/extension.js'
import type { RoomSnapshotMetadata } from './shared/protocol.js'
import { assert } from './utils/assert.js'

/** Room's own replacer once Room's server code is loaded; until then no value is a room's. */
function roomServerReplacer(
  prefix: string,
  own: (server: RoomServer) => ReplacerType<TypeContract, ServerReplacerContext>,
): ReplacerType<TypeContract, ServerReplacerContext> {
  return {
    prefix,
    detect(value): value is unknown {
      const server = loadedRoomServer()
      return server !== undefined && own(server).detect(value)
    },
    replace(value, context) {
      const server = loadedRoomServer()
      assert(server !== undefined)
      return own(server).replace(value, context)
    },
  }
}

/** A room that is still opening goes as an empty one, which its page then gets the members of. */
const openingRoomReplacer: ReplacerType<
  TypeContract<OpeningRoom, never, RoomSnapshotMetadata>,
  ServerReplacerContext
> = {
  prefix: SERIALIZER_PREFIX_ROOM,
  detect: (value): value is OpeningRoom => OpeningRoom.isOpeningRoom(value),
  replace(room, context) {
    const { validators, page, maxFrameBytes } = context
    const end = context.createBroadcastChannel()
    const metadata = room._openStub({
      end,
      publishShield: validators.get('data'),
      presenceShield: validators.get('presence'),
      page,
    })
    if (maxFrameBytes) metadata.maxFrameBytes = maxFrameBytes
    return {
      metadata,
      close: async () => void (await end.close()),
      abort: (abortError) => end.abort(abortError.abortValue),
    }
  },
}

config.extensions.push({
  name: 'room',
  responseTypes: [
    openingRoomReplacer,
    roomServerReplacer(SERIALIZER_PREFIX_ROOM, (server) => server.roomReplacer),
    roomServerReplacer(SERIALIZER_PREFIX_ROOM_PARTICIPANT, (server) => server.roomParticipantReplacer),
    roomServerReplacer(SERIALIZER_PREFIX_ROOM_REMOTE, (server) => server.roomRemoteReplacer),
  ],
})
