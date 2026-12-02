export { testSlowPost, SLOW_POST_THROTTLE }

import { page, test, expect, autoRetry, getServerUrl } from '@brillout/test-e2e'
import { navigate, getResult } from '../../e2e-utils'

/** The `config.channel.sseFlushThrottle` of the lane that runs this suite: the page confirms once a second. */
const SLOW_POST_THROTTLE = 1000

function testSlowPost() {
  // 60/s of 4 KiB for 5 s, on a link that keeps up.
  test('channel: a lossy broadcast on SSE whose POSTs go once a second delivers every message on a link that keeps up', async () => {
    await navigate(`${getServerUrl()}/channel`)
    await page.click('#channel-test-lossy-ticker')
    await autoRetry(
      async () => {
        const { lossyTicker } = await getResult<{
          lossyTicker: { received: number; last: number | undefined; worstMs: number } | null
        }>('#channel-state')
        expect(lossyTicker).deep.equal({ ...lossyTicker, received: 300, last: 299 })
      },
      { timeout: 40_000 },
    )
  })
}
