export { PROBLEMS, problemOf }
export type { Problem, Test }

type Problem = { id: string; title: string; task: string; starter: string; tests: Test[] }
/** Passes when `call` returns the value that `expected` spells. */
type Test = { call: string; expected: string }

const PROBLEMS: Problem[] = [
  {
    id: 'shorten',
    title: 'Shorten repeats',
    task: 'Replace each run of repeated letters with one letter and its count. Leave single letters alone.',
    starter: `function shorten(text: string): string {
  let result = ''
  let count = 1
  for (let i = 0; i < text.length; i++) {
    if (text[i] === text[i + 1]) {
      count++
      continue
    }
    result += text[i] + count
    count = 1
  }
  return result
}
`,
    tests: [
      { call: `shorten('aaabbb')`, expected: `'a3b3'` },
      { call: `shorten('zzzzzzzzzzzz')`, expected: `'z12'` },
      { call: `shorten('')`, expected: `''` },
      { call: `shorten('aab')`, expected: `'a2b'` },
    ],
  },
  {
    id: 'roman',
    title: 'Roman numerals',
    task: 'Write a number in Roman numerals. A smaller one before a larger one is subtracted: 4 is IV.',
    starter: `const numerals: [number, string][] = [
  [1000, 'M'],
  [500, 'D'],
  [100, 'C'],
  [50, 'L'],
  [10, 'X'],
  [5, 'V'],
  [1, 'I'],
]

function toRoman(n: number): string {
  let result = ''
  for (const [value, numeral] of numerals) {
    while (n >= value) {
      result += numeral
      n -= value
    }
  }
  return result
}
`,
    tests: [
      { call: `toRoman(3)`, expected: `'III'` },
      { call: `toRoman(2027)`, expected: `'MMXXVII'` },
      { call: `toRoman(4)`, expected: `'IV'` },
      { call: `toRoman(1994)`, expected: `'MCMXCIV'` },
    ],
  },
  {
    id: 'meetings',
    title: 'Busy hours',
    task: 'Each meeting has a start and an end hour. Join those that overlap or touch, earliest first.',
    starter: `type Meeting = [start: number, end: number]

function busyHours(meetings: Meeting[]): Meeting[] {
  const busy: Meeting[] = []
  for (const [start, end] of meetings) {
    busy.push([start, end])
  }
  return busy
}
`,
    tests: [
      { call: `busyHours([[9, 10], [13, 14]])`, expected: `[ [ 9, 10 ], [ 13, 14 ] ]` },
      { call: `busyHours([[9, 11], [10, 12]])`, expected: `[ [ 9, 12 ] ]` },
      { call: `busyHours([[9, 10], [10, 11]])`, expected: `[ [ 9, 11 ] ]` },
      { call: `busyHours([[14, 15], [9, 17]])`, expected: `[ [ 9, 17 ] ]` },
    ],
  },
  {
    id: 'brackets',
    title: 'Matching brackets',
    task: 'Tell whether every bracket is closed by one of its own kind, in the right order.',
    starter: `function isBalanced(text: string): boolean {
  let open = 0
  for (const character of text) {
    if ('([{'.includes(character)) open++
    if (')]}'.includes(character)) open--
  }
  return open === 0
}
`,
    tests: [
      { call: `isBalanced('list[(a + b) * 2]')`, expected: `true` },
      { call: `isBalanced('(()')`, expected: `false` },
      { call: `isBalanced('(]')`, expected: `false` },
      { call: `isBalanced(')(')`, expected: `false` },
    ],
  },
  {
    id: 'countdown',
    title: 'Countdown',
    task: 'Count down to zero, with a short wait between numbers. The tests collect what you yield.',
    starter: `function wait(ms: number) {
  return new Promise((resolve) => setTimeout(resolve, ms))
}

async function* countdown(from: number) {
  for (let n = from; n > 0; n--) {
    console.log(n)
    yield n
    await wait(250)
  }
}
`,
    tests: [
      { call: `await Array.fromAsync(countdown(3))`, expected: `[ 3, 2, 1, 0 ]` },
      { call: `await Array.fromAsync(countdown(0))`, expected: `[ 0 ]` },
      { call: `await Array.fromAsync(countdown(5))`, expected: `[ 5, 4, 3, 2, 1, 0 ]` },
    ],
  },
]

function problemOf(id: string | undefined): Problem {
  return PROBLEMS.find((problem) => problem.id === id) ?? PROBLEMS[0]
}
