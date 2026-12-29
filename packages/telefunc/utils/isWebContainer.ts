export { isWebContainer }

/** On StackBlitz, Node.js runs in the browser: it can't start another program. */
function isWebContainer(): boolean {
  return process.versions.webcontainer !== undefined
}
