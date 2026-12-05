export { applyShield }

import { shieldApply, shieldIsMissing, logShieldError } from '../shield.js'
import { stringify } from '@brillout/json-serializer/stringify'
import { assertWarning } from '../../../utils/assert.js'
import { isProduction } from '../../../utils/isProduction.js'
import type { Telefunction } from '../types.js'
import type { ConfigResolved } from '../serverConfig.js'

function applyShield(runContext: {
  telefunction: Telefunction
  telefunctionName: string
  telefuncFilePath: string
  telefunctionArgs: unknown[]
  serverConfig: Pick<ConfigResolved, 'log'>
}): { isValidRequest: boolean } {
  const { telefunction, telefunctionArgs, telefunctionName, telefuncFilePath } = runContext

  const hasShield = !shieldIsMissing(telefunction)
  // No build generates a shield for the `telefunctions` passed to `serve()`: without shield(), they accept no argument.
  if (!hasShield && telefuncFilePath === '' && telefunctionArgs.length > 0) {
    logShieldError(
      {
        telefunctionName,
        telefuncFilePath,
        subject: 'the arguments passed',
        wrongType: `${telefunctionArgs.length} arguments to a telefunction without shield(), see https://telefunc.com/shield`,
        extra: `Arguments: \`${serializeArguments(telefunctionArgs)}\`.`,
      },
      runContext.serverConfig.log.shieldErrors,
    )
    return { isValidRequest: false }
  }
  if (isProduction()) {
    assertWarning(
      hasShield || telefunctionArgs.length === 0,
      `The telefunction ${telefunctionName}() (${telefuncFilePath}) accepts arguments yet is missing shield(), see https://telefunc.com/shield`,
      { onlyOnce: true },
    )
  }
  if (!hasShield) {
    return { isValidRequest: true }
  }

  const applyResult = shieldApply(telefunction, telefunctionArgs)
  if (applyResult === true) {
    return { isValidRequest: true }
  }

  logShieldError(
    {
      telefunctionName,
      telefuncFilePath,
      subject: 'the arguments passed',
      wrongType: applyResult,
      extra: `Arguments: \`${serializeArguments(telefunctionArgs)}\`.`,
    },
    runContext.serverConfig.log.shieldErrors,
  )

  return { isValidRequest: false }
}

// The arguments may hold values JSON can't express, such as a `BigInt` or a callback.
function serializeArguments(args: unknown[]): string {
  try {
    return stringify(args, {
      replacer: (_key, value) => (typeof value === 'function' ? { replacement: '[Function]' } : undefined),
    })
  } catch {
    return '[unserializable arguments]'
  }
}
