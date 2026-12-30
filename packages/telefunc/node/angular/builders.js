import { copyFileSync, writeFileSync } from 'node:fs'

const angular = new URL('./src/builders/', import.meta.resolve('@angular/build/package.json'))
const out = new URL('../../dist/node/angular/', import.meta.url)
const builders = {}

for (const [name, builder] of Object.entries({ build: 'application', serve: 'dev-server', test: 'unit-test' })) {
  const schema = `./${name}.json`
  copyFileSync(new URL(`${builder}/schema.json`, angular), new URL(schema, out))
  builders[name] = { implementation: `./${name}.js`, schema, description: `Angular ${name} with Telefunc` }
}

writeFileSync(new URL('package.json', out), JSON.stringify({ type: 'module', builders: './builders.json' }))
writeFileSync(new URL('builders.json', out), JSON.stringify({ builders }))
