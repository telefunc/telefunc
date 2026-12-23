export { someFunc as onLoad, onStream, onUpload, onCallback }

const someFunc = async ({ name }: { name: string }) => {
  const message = 'Welcome ' + name
  return { message }
}

async function* onStream() {
  yield 'hello stream'
}

async function onUpload(first: File, onDone: () => Promise<string>, second: File) {
  return [await first.text(), await onDone(), await second.text()]
}

async function onCallback() {
  return async () => 'called back'
}
