export { applyShield }

import { shieldApply, shieldIsMissing, logShieldError } from '../shield.js'
import { formatTelefuncId } from '../../../shared/TelefuncId.js'
import { assertWarning } from '../../../utils/assert.js'
import { isProduction } from '../../../utils/isProduction.js'
import type { Telefunction } from '../types.js'
import type { ConfigResolved } from '../serverConfig.js'

function applyShield(runContext: {
  telefunction: Telefunction
  telefunctionName: string
  telefuncFilePath?: string
  telefunctionArgs: unknown[]
  serverConfig: Pick<ConfigResolved, 'log'>
}): { isValidRequest: boolean } {
  const { telefunction, telefunctionArgs, telefunctionName, telefuncFilePath } = runContext

  const hasShield = !shieldIsMissing(telefunction)
  if (isProduction()) {
    assertWarning(
      hasShield || telefunctionArgs.length === 0,
      `The telefunction ${formatTelefuncId(runContext)} accepts arguments yet is missing shield(), see https://telefunc.com/shield`,
      { onlyOnce: true },
    )
  }
  if (!hasShield) {
    // No build generates a shield for the `telefunctions` passed to `serve()`: without shield(), they accept no argument.
    if (telefuncFilePath === undefined && telefunctionArgs.length > 0) {
      const wrongType = `${telefunctionArgs.length} arguments to a telefunction without shield(), see https://telefunc.com/shield`
      logShieldError(
        { telefunctionName, subject: 'the arguments passed', wrongType },
        runContext.serverConfig.log.shieldErrors,
      )
      return { isValidRequest: false }
    }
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
      extra: `Arguments: \`${JSON.stringify(telefunctionArgs)}\`.`,
    },
    runContext.serverConfig.log.shieldErrors,
  )

  return { isValidRequest: false }
}
