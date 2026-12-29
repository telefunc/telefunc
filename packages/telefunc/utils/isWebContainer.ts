export { isWebContainer }

/** Whether it runs on StackBlitz: Node.js in the browser */
function isWebContainer(): boolean {
  return process.versions.webcontainer !== undefined
}
