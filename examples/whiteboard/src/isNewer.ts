export { isNewer }

type Version = { version: number; versionNonce: number }

/** Which of two versions of an element everyone keeps, by the rule of Excalidraw's `reconcileElements()`. */
function isNewer(element: Version, other: Version | undefined): boolean {
  if (!other) return true
  if (element.version === other.version) return element.versionNonce < other.versionNonce
  return element.version > other.version
}
