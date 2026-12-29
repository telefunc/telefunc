// Compares the checks of `shield()` with the algorithm that Shield.lean proves right: the same types and values to both.
//
//   node compare.ts                      without Lean, for CI: some of both, against the proven answers in answers.txt
//   node compare.ts small <part> <parts>   all types and values up to a size, against the proven program
//   node compare.ts random <seed> <count>  random ones, most of them almost of their type
//   node compare.ts numbers              what counts as a number in a template, and as a key
//   node compare.ts write                writes answers.txt again
//
// The last four need the proven program, in PROGRAM. `./build.sh <folder>` makes it, with Lean. DIST: the build to check.

import { spawn } from 'node:child_process'
import { createHash } from 'node:crypto'
import { readFileSync, writeFileSync } from 'node:fs'
import { createInterface } from 'node:readline'
import { Random } from './randomCases.ts'
import { getTypes, getValues } from './smallCases.ts'
import { made, opaque, packageNames, writeTable, writeValue, type Entry } from './text.ts'

const { DIST = '../../packages/telefunc/dist', PROGRAM = './shield' } = process.env
const folder = `${DIST}/node/server/shield`
const { TypeTable } = await import(`${folder}/types/TypeTable.js`)
const { readValue, refuseUndeclared, dropUndeclared } = await import(`${folder}/types/readValue.js`)
const { Mismatch } = await import(`${folder}/types/Mismatch.js`)
const { addPackageType } = await import(`${folder}/builtin.js`)
const { isOfTemplate } = await import(`${folder}/types/isOfTemplate.js`)
const { scalars } = await import(`${folder}/types/scalars.js`)
const { findShielded } = await import(`${folder}/types/findShielded.js`)
const { ValueShield } = await import(`${folder}/ValueShield.js`)
const { config } = await import(`${DIST}/node/server/index.js`)
config.log = { shieldErrors: { dev: false, prod: false } }
for (const name of packageNames) addPackageType(name, (value: unknown) => opaque[name]?.includes(Object(value)))

const ANSWERS = new URL('./answers.txt', import.meta.url)
type Sizes = { types: number; values: number }
type Case = { question: string; answer: string }
/** A type with its cases, and what the checks say to each */
type Cases = { table: string; cases: Case[] }

/** The cases of CI: small ones, then random ones */
const CI_SIZES = { types: 4, values: 2 }
const CI_RANDOM = 100_000
/** All types of the first size with all values of the second */
const SIZES = [
  { types: 5, values: 3 },
  { types: 4, values: 4 },
]
const TABLES_AT_ONCE = 200

/** What the checks say, in the form of Program.lean's `answer()` */
class Checks {
  private readonly table
  private readonly type
  private readonly places = new Map<unknown, number>()

  constructor(entries: readonly Entry[]) {
    this.table = new TypeTable(JSON.stringify(entries))
    this.type = this.table.get(0)
    for (const [place, entry] of entries.entries()) {
      if (entry.kind === 'shielded') this.places.set(this.table.get(place), place)
    }
  }

  getAnswer(value: unknown, text: string): string {
    const accepted = this.getAccepted(value)
    const read = readValue(this.type, value, dropUndeclared, made)
    if (read instanceof Mismatch) return `${accepted}|0|`
    if (read === value) return `${accepted}|${text}|${this.findShielded(value)}`
    return `${accepted}|${writeValue(read)}|${this.findShielded(value)}`
  }

  /** What a page sends as `a`, for a function or a channel whose types are at `places` */
  getShieldAnswer(places: number[], value: unknown): string {
    const shield = new ValueShield({ telefunctionName: 'onCall', telefuncFilePath: '/a.telefunc.ts' })
    for (const place of places) shield.addType(this.table.get(place))
    if (shield.refuses('a', value)) return '0'
    return '1'
  }

  private getAccepted(value: unknown): string {
    const read = readValue(this.type, value, refuseUndeclared, made)
    if (read instanceof Mismatch) return '0'
    if (Object.is(read, value)) return '1'
    return 'changed'
  }

  private findShielded(value: unknown): string {
    const found: [id: number, place: number][] = []
    for (const [inner, type] of findShielded(this.type, value, made)) {
      found.push([Number(writeValue(inner).slice(2, -1)), this.places.get(type) ?? -1])
    }
    found.sort(([id, place], [otherId, otherPlace]) => id - otherId || place - otherPlace)
    return found.map(([id, place]) => `${id}:${place}`).join(',')
  }
}

/** The proven program. It answers in order. */
class Program {
  private readonly child = spawn(PROGRAM, { stdio: ['pipe', 'pipe', 'inherit'] })
  private readonly lines = createInterface({ input: this.child.stdout })[Symbol.asyncIterator]()

  async ask(question: string, count: number): Promise<string[]> {
    // An empty line makes it send what it has
    this.child.stdin.write(`${question}\n`)
    const answers: string[] = []
    while (answers.length < count) {
      const { value, done } = await this.lines.next()
      if (done) throw new Error('The proven program ended')
      answers.push(value)
    }
    return answers
  }

  end(): void {
    this.child.stdin.end()
  }
}

/** Collects questions with the answers of the checks, and compares them with those of the proven program. */
class Comparison {
  count = 0
  different = 0
  /** What the cases are like: values that the automatic checks accept, those that `shield.type` leaves fields out of, and
   *  those with functions or channels */
  private accepted = 0
  private changed = 0
  private shielded = 0
  private readonly program = new Program()
  private question = ''
  private answers: string[] = []
  private asked: string[] = []
  private tables = 0

  async add({ table, cases }: Cases): Promise<void> {
    this.question += table
    this.tables++
    for (const { question, answer } of cases) {
      this.question += question
      this.answers.push(answer)
      this.asked.push(table + question)
    }
    if (this.tables >= TABLES_AT_ONCE || this.answers.length > 20_000) await this.compareAll()
  }

  private async compareAll(): Promise<void> {
    const { question, answers, asked } = this
    this.question = ''
    this.answers = []
    this.asked = []
    this.tables = 0
    const proven = await this.program.ask(question, answers.length)
    this.count += answers.length
    for (const [i, answer] of answers.entries()) {
      this.countKind(answer)
      if (proven[i] === answer) continue
      this.different++
      if (this.different <= 20) console.log(`${asked[i]}  proven: ${proven[i]}\n  checks: ${answer}`)
    }
  }

  private countKind(answer: string): void {
    const [accepted, read, found] = answer.split('|')
    if (accepted === '1') this.accepted++
    if (accepted === '0' && read !== undefined && read !== '0') this.changed++
    if (found) this.shielded++
  }

  async end(): Promise<void> {
    await this.compareAll()
    this.program.end()
    const { accepted, changed, shielded } = this
    console.log(`${this.count} cases, ${this.different} different`)
    console.log(`${accepted} accepted, ${changed} with fields left out, ${shielded} with functions or channels`)
    if (this.count === 0 || this.different > 0) process.exitCode = 1
  }
}

/** Every `parts`-th type, from `part` on */
function* getSmallCases(sizes: Sizes, part = 0, parts = 1): Generator<Cases> {
  const values = getValues(sizes.values).map((value) => ({ value, text: writeValue(value) }))
  let place = 0
  for (const entries of getTypes(sizes.types)) {
    if (place++ % parts !== part) continue
    const checks = new Checks(entries)
    const cases = values.map(({ value, text }) => ({ question: `V${text}\n`, answer: checks.getAnswer(value, text) }))
    yield { table: writeTable(entries), cases }
  }
}

function* getRandomCases(seed: number, count: number): Generator<Cases> {
  const random = new Random(seed)
  for (let done = 0; done < count; ) {
    const entries = random.getTable()
    const checks = new Checks(entries)
    const cases = Array.from({ length: 40 }, () => getRandomCase(random, entries, checks))
    cases.push(...getShieldCases(random, entries, checks))
    done += cases.length
    yield { table: writeTable(entries), cases }
  }
}

function getRandomCase(random: Random, entries: readonly Entry[], checks: Checks): Case {
  const value = random.getValue(entries, 0)
  const text = writeValue(value)
  const answer = checks.getAnswer(value, text)
  if (writeValue(value) !== text) throw new Error(`The value changed: ${writeTable(entries)}${text}`)
  return { question: `V${text}\n`, answer }
}

/** What a page sends to a function or a channel that is at some of the places */
function getShieldCases(random: Random, entries: readonly Entry[], checks: Checks): Case[] {
  const all = entries.flatMap((entry, place) => {
    if (entry.kind === 'shielded') return [{ place, type: entry.shields.a }]
    return []
  })
  if (all.length === 0) return []
  const places = all.filter(() => random.once(2)).map(({ place }) => place)
  const { type = 'any' } = random.pick(all)
  const value = random.getValue(entries, type)
  const question = `L[${places.map((place) => `${place};`).join('')}]${writeValue(value)}\n`
  return [{ question, answer: checks.getShieldAnswer(places, value) }]
}

async function compareSmall(part: number, parts: number): Promise<void> {
  const comparison = new Comparison()
  for (const sizes of SIZES) {
    for (const cases of getSmallCases(sizes, part, parts)) await comparison.add(cases)
  }
  await comparison.end()
}

async function compareRandom(seed: number, count: number): Promise<void> {
  const comparison = new Comparison()
  for (const cases of getRandomCases(seed, count)) await comparison.add(cases)
  await comparison.end()
}

/** Every text of up to `length` of `characters` */
const NUMBERS = [
  { characters: '-0129.e+ x', length: 6 },
  { characters: '-017aGxXbBoOE\t', length: 4 },
]

async function compareNumbers(): Promise<void> {
  const comparison = new Comparison()
  for (const { characters, length } of NUMBERS) {
    let texts = ['']
    for (let i = 0; i <= length; i++) {
      if (i > 0) texts = texts.flatMap((text) => [...characters].map((character) => text + character))
      for (let start = 0; start < texts.length; start += 1000) {
        const cases = texts.slice(start, start + 1000).map(getNumberCase)
        await comparison.add({ table: '', cases })
      }
    }
  }
  await comparison.end()
}

/** Whether `text` is one for `${number}` in a template, and whether it's a key of `Record<number, X>` */
function getNumberCase(text: string): Case {
  const inTemplate = isOfTemplate(text, ['', ''], ['number'])
  const isKey = scalars.numericString.fits(text)
  return { question: `N"${text}"\n`, answer: `${Number(inTemplate)}${Number(isKey)}` }
}

function* getCiCases(): Generator<Cases> {
  yield* getSmallCases(CI_SIZES)
  yield* getRandomCases(1, CI_RANDOM)
}

/** What answers.txt has for a type. A wrong answer has the same hash once in 65,536 times. */
function hash(answers: string[]): string {
  return createHash('sha256').update(answers.join('\n')).digest('hex').slice(0, 4)
}

async function writeAnswers(): Promise<void> {
  const program = new Program()
  const hashes: string[] = []
  for (const { table, cases } of getCiCases()) {
    const questions = cases.map(({ question }) => question).join('')
    hashes.push(hash(await program.ask(table + questions, cases.length)))
  }
  program.end()
  const lines: string[] = []
  while (hashes.length > 0) lines.push(hashes.splice(0, 24).join(' '))
  writeFileSync(ANSWERS, `${lines.join('\n')}\n`)
}

function compareWithAnswers(): void {
  const proven = readFileSync(ANSWERS, 'utf8').trimEnd().split(/\s/)
  let count = 0
  let types = 0
  let different = 0
  for (const { table, cases } of getCiCases()) {
    count += cases.length
    if (hash(cases.map(({ answer }) => answer)) === proven[types++]) continue
    different++
    if (different <= 20) console.log(`Another answer than the proven one, for a value of ${table}`)
  }
  console.log(`${count} cases of ${types} types, ${different} types different`)
  if (types === proven.length && different === 0) return
  console.log('`small` and `random` say which value it is, see the top of compare.ts')
  process.exitCode = 1
}

const [mode, first, second] = process.argv.slice(2)
if (mode === 'small') await compareSmall(Number(first), Number(second))
else if (mode === 'random') await compareRandom(Number(first), Number(second))
else if (mode === 'numbers') await compareNumbers()
else if (mode === 'write') await writeAnswers()
else compareWithAnswers()
