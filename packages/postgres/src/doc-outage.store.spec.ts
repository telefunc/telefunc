import { docOutageCases } from '../../redis/test/docOutageCases.js'
import { atAnotherServer, rows, databases } from '../test/documents.js'

docOutageCases(databases, rows, atAnotherServer)
