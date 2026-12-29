export async function onHello(name: string) {
  return `Hello ${name}`
}

export async function onGreeter() {
  return async (name: string) => `Hello again ${name}`
}
