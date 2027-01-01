import { exports } from 'cloudflare:workers'
import { Telefunc } from 'telefunc/cloudflare'
import { Room } from '@telefunc/room'

const app = new Telefunc()
export class TelefuncDurableObject extends app.TelefuncDurableObject {
  schema() {
    const schema = this.ctx.storage.sql
      .exec("SELECT name, sql FROM sqlite_master WHERE type IN ('table', 'index') ORDER BY name")
      .toArray()
    return { schema, version: this.ctx.storage.kv.get('telefunc:extension').schema }
  }
}

export default {
  async fetch(request) {
    const { id, stage } = await request.json()
    if (id === stage) await Room.create(id, { meta: { title: id }, emptyTimeout: Infinity })
    const room = await Room.get(id)
    const meta = room.meta
    await Room.updateMeta(id, { last: stage })
    const object = exports.TelefuncDurableObject.getByName('__telefunc_room__:' + id)
    return Response.json({ meta, ...(await object.schema()) })
  },
}
