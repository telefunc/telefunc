// Import this when registering an extension that opens channels during serialization.
import * as channels from './channels.js'
import { linkChannels } from '../../../client/remoteTelefunctionCall/loadClientCode.js'

linkChannels(channels)
