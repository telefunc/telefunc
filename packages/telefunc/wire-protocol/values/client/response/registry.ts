export { ResponseValues }
export type { FeatureResponseTypes }

import { parse } from '@brillout/json-serializer/parse'
import type { ClientReviverContext, ReviverType, TypeContract } from '../../types.js'
import { assert } from '../../../../utils/assert.js'
import { isObject } from '../../../../utils/isObject.js'
import type { Feature, Features } from '../loadFeatures.js'
import { replaceParsedValues } from './replaceParsedValues.js'
import { isPendingValue, PendingValue, resolvePendingValues } from './PendingValue.js'
import {
  SERIALIZER_PREFIX_STEM,
  SERIALIZER_PREFIX_GENERATOR,
  SERIALIZER_PREFIX_STREAM,
  SERIALIZER_PREFIX_FILE,
  SERIALIZER_PREFIX_BLOB,
  SERIALIZER_PREFIX_FILE_DOWNLOAD,
  SERIALIZER_PREFIX_BLOB_DOWNLOAD,
  SERIALIZER_PREFIX_PROMISE,
  SERIALIZER_PREFIX_CHANNEL,
  SERIALIZER_PREFIX_FUNCTION,
  SERIALIZER_PREFIX_BROADCAST,
} from '../../../constants.js'

/** The feature of each built-in tag: a feature's module revives each of its tags, and no other
 *  (`FeatureResponseTypes`). */
const FEATURE_OF_PREFIX = {
  [SERIALIZER_PREFIX_GENERATOR]: 'streams',
  [SERIALIZER_PREFIX_STREAM]: 'streams',
  [SERIALIZER_PREFIX_FILE]: 'streams',
  [SERIALIZER_PREFIX_BLOB]: 'streams',
  [SERIALIZER_PREFIX_FILE_DOWNLOAD]: 'streams',
  [SERIALIZER_PREFIX_BLOB_DOWNLOAD]: 'streams',
  [SERIALIZER_PREFIX_PROMISE]: 'streams',
  [SERIALIZER_PREFIX_CHANNEL]: 'channels',
  [SERIALIZER_PREFIX_FUNCTION]: 'channels',
  [SERIALIZER_PREFIX_BROADCAST]: 'broadcasts',
} as const satisfies Record<string, Feature>
type BuiltInPrefix = keyof typeof FEATURE_OF_PREFIX
type PrefixOf<F extends Feature> = {
  [P in BuiltInPrefix]: (typeof FEATURE_OF_PREFIX)[P] extends F ? P : never
}[BuiltInPrefix]

/** The revivers of a feature's module, by the tags `FEATURE_OF_PREFIX` gives the feature. */
type FeatureResponseTypes<F extends Feature> = Record<PrefixOf<F>, ClientResponseType>
type LoadedResponseTypes = { [F in Feature]?: { responseTypes: FeatureResponseTypes<F> } }

type ClientResponseType = ReviverType<TypeContract, ClientReviverContext>
type TagType =
  | { prefix: BuiltInPrefix; feature: Feature }
  | { prefix: string; feature?: never; extension: ClientResponseType }
/** `nested`: the tags its metadata holds. */
type ResponseTag = { type: TagType; metadata: unknown; nested: ResponseTag[] }

/** The serializer visits value strings, including those inside tag metadata, before any live value is created. */
class ResponseValues {
  private readonly value: unknown
  private tags?: Map<string, ResponseTag>
  private features?: Set<Feature>

  constructor(body: string, extensions: ClientResponseType[], streamsRideChannels: boolean) {
    /** The `nested` tags of the metadata being parsed. */
    let enclosing: ResponseTag[] | undefined
    this.value = parse(body, {
      reviver: (_path, wire, parseMetadata) => {
        const existing = this.tags?.get(wire)
        if (existing) {
          enclosing?.push(existing)
          return { replacement: existing }
        }

        const type = responseType(wire, extensions)
        if (!type) return undefined
        // An extension's value creates what its own client code loaded.
        if (type.feature !== undefined) {
          const features = (this.features ??= new Set())
          features.add(type.feature)
          if (type.feature === 'streams' && streamsRideChannels) features.add('channels')
        }

        const outer = enclosing
        const nested: ResponseTag[] = (enclosing = [])
        const metadata = parseMetadata(wire.slice(type.prefix.length))
        enclosing = outer
        const tag = { type, metadata, nested }
        enclosing?.push(tag)
        const tags = (this.tags ??= new Map())
        tags.set(wire, tag)
        return { replacement: tag }
      },
    })
  }

  missingFeatures(loaded: Features): Feature[] | undefined {
    return this.features && [...this.features].filter((feature) => !loaded[feature])
  }

  /** The values as the app gets them, once the files they hold are downloaded. A tag whose metadata holds a file still
   *  downloading revives once it is, so that its reviver gets the file as the app does. */
  async revive(
    context: ClientReviverContext,
    handOut: (revived: ReturnType<ClientResponseType['revive']>) => unknown,
    loaded: Features,
  ): Promise<unknown> {
    if (!this.tags) return this.value
    const replacements = new Map<object, unknown>()
    const revived = new Set<unknown>()
    const isRevived = (value: object) => revived.has(value)
    const pendingValues: PendingValue<unknown>[] = []
    // A tag is stored after its metadata, so nested values revive first and repeated wire tags share one value.
    for (const tag of this.tags.values()) {
      const { type } = tag
      const reviver = type.feature !== undefined ? builtInReviver(loaded, type.feature, type.prefix) : type.extension
      assert(reviver)
      const metadata = replaceParsedValues(tag.metadata, replacements)
      assert(isObject(metadata))
      const revive = (revivable: Record<string, unknown>) => handOut(reviver.revive(revivable, context))
      const downloading = tag.nested.map((nested) => replacements.get(nested)).filter(isPendingValue)
      const value =
        downloading.length === 0
          ? revive(metadata)
          : new PendingValue(reviveDownloaded(metadata, downloading, isRevived, revive))
      replacements.set(tag, value)
      if (isPendingValue(value)) pendingValues.push(value)
      else revived.add(value)
    }
    const value = replaceParsedValues(this.value, replacements)
    return pendingValues.length > 0 ? resolvePendingValues(value, pendingValues, isRevived) : value
  }
}

/** Revives a tag once the files its metadata holds are downloaded. */
async function reviveDownloaded(
  metadata: Record<string, unknown>,
  downloading: PendingValue<unknown>[],
  isRevived: (value: object) => boolean,
  revive: (metadata: Record<string, unknown>) => unknown,
): Promise<unknown> {
  const resolved = await resolvePendingValues(metadata, downloading, isRevived)
  assert(isObject(resolved))
  return revive(resolved)
}

function responseType(wire: string, extensions: ClientResponseType[]): TagType | undefined {
  if (wire.startsWith(SERIALIZER_PREFIX_STEM)) {
    const prefix = wire.slice(0, wire.indexOf(':') + 1) as BuiltInPrefix
    if (Object.prototype.hasOwnProperty.call(FEATURE_OF_PREFIX, prefix)) {
      return { prefix, feature: FEATURE_OF_PREFIX[prefix] }
    }
  }
  for (const extension of extensions) {
    if (wire.startsWith(extension.prefix)) return { prefix: extension.prefix, extension }
  }
}

function builtInReviver<F extends Feature>(
  loaded: LoadedResponseTypes,
  feature: F,
  prefix: PrefixOf<F>,
): ClientResponseType | undefined {
  return loaded[feature]?.responseTypes[prefix]
}
