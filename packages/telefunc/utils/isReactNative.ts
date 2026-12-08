export { isReactNative }

function isReactNative(): boolean {
  return globalThis.navigator?.product === 'ReactNative'
}
