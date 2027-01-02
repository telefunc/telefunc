# `@telefunc/room` architecture

A map for reading the code. The user docs are `docs/pages/room/+Page.mdx`; this file says how the parts fit and what
the private nouns mean.

## The path of a call

```
user code ──► Room (ServerRoom, the user's facade)              client: ClientRoom ◄── its stub's channel
                ▼                                                                       ▲
              handle (RoomHandle, one per Room.get())                                   │
                │  permissions, tail, stubs, participants, listeners                    │
                ▼                                                                       │
              replica (RoomReplica, one per room per process) ── model (RoomModel) ── states (RoomState)
                │  lease, heartbeat, demand, authority sync
                ▼
              lane plan (LanePlan) ── which lanes this process subscribes, from its holders' wants
                │
                ▼
              plane (RoomPlane) ── checks the driver's orderings, shares lane subscriptions
                │
                ▼
              driver (RoomDriver: memory, Redis, Postgres or Cloudflare) ── the room's authority:
                   head, cells, lanes, retained frames, directory
```

A write goes down the same path: the handle's `RoomWrites` runs a store function (`server/store/`), which runs an
operation or a cell exchange on the driver, then commits an event on a lane. Every process with the lane subscribed,
this one too, applies the event to its model, and its views tell their listeners.

Each public call gets a `RoomStore`, and so does one-off work that must survive a short outage, such as reading a kept
message. If the store is away or busy and refused a step before it ran, the call repeats that step within one
`reconnectTimeout`. A message goes through its driver's own sender, which keeps the order and decides when it goes
again. Lease renewals and sweeps come back on their own schedule, so they try each step once (`RoomPlane.direct`).
A participant's leave waits for writes that have passed their rules to commit. A rule, a private reply or an after-hook
can itself await leave.

Each write names its actor, a page or server code. Before a page's, `RoomWrites` or `Admissions` asks what `Room.allow()`
was given (`server/PageRules.ts`); server code's is never asked.

## Glossary

Room's state at its authority (the driver's; `backend/contract.ts`):

| Term | Meaning |
| --- | --- |
| authority | where a room's state lives and is ordered: the memory driver's maps, Redis, Postgres or the room's Durable Object on Cloudflare (`cloudflare/RoomAuthority.ts`). |
| head | a room's root record: which incarnation is current, its state (`open`, `closing`, `closed`), its config, and when it lapses, which an open one never does on Cloudflare, where a room's object closes an unheld room itself. Only compare-exchanged. |
| incarnation (`inc`) | one life of a room, from create to close. A room recreated under the same id is a new incarnation, and everything below is scoped to one. |
| cell | one versioned value in a room incarnation, such as a member record or a lease. An operation or a compare-exchange writes it. |
| hold | what keeps a room open. The room counts visible members and page views. When the last goes, the close timeout starts (`lifecycle/hold.ts`). On Cloudflare the alarm checks the count and closes the room in one transaction (`RoomAuthority.closeDue()`). |
| operation | a whole write (join, leave, a member's or the room's meta write) as one pure plan whose writes the driver applies atomically (`backend/operation.ts`, `server/store/roomOperations.ts`). Memory runs it inline, and Cloudflare in one transaction in the authority. Redis and Postgres plan it in this process, reading cells as needed. They validate and apply the plan in one script or transaction and plan again if any cell changed. |
| lane | an ordered stream of an incarnation's commits, each with a seq: one semantic (messages), one control (membership, meta, close), one demand, one inbox per member (DMs), one binary per (member, track), one per part, between the servers that have it open. The presence lane carries unordered relays without replay. |
| retained | a lane's last frame, replayed to a holder when it starts wanting that lane (`publish(…, { retain: true })`). |
| directory | the listing `Room.list()` pages through, and the due-check index that closes lapsed rooms. |
| handoff token (Redis and Postgres) | a token a commit carries so the committer knows when its own subscriptions saw it. |

A room in one process (`server/`):

| Term | Meaning |
| --- | --- |
| handle | one `Room.get()`'s `RoomHandle`: its permissions, tail, stubs, participants and listeners. The user gets `ServerRoom`, a facade over it; Room's own code gets the handle (`handleOf(room)`). |
| replica | the one `RoomReplica` per room per process that every handle shares: the model, the lane plan, the lease, the heartbeat and the demand. It keeps the handles it serves, and what they are to the room (observed, listened, a tail held, the members owned), in the methods each change of a handle goes through; the lane plan reads those roles as data. |
| model | a room's members, meta and closure as one side knows them (`RoomModel`). |
| state | one side's listeners on a model, the app's and the package fields', and the wants they amount to (`RoomState`). |
| view | the public room for one adder, the app or a package's field, with the participants it hands out (`RoomView` over `RoomRemotes`). |
| stub | the server end of a client's room: what the client wants, and the members it joined (`RoomStub`). |
| holder | anything lanes replay into: a stub, or the handle's own listeners (`LaneHolder`). |
| wants | what a holder asks for: text and binary per member and track (`WantsIndex`), and presence (`PresenceExchange`). |
| tail | the recent messages a handle holds between its serialization and its client's first subscribe (`TailHold`). |
| admission | a join under way through one handle: a page's rule, then its inbox, then its record and join event (`Admission`). |
| lease | a process's claim on the members and views it hosts, a cell that lapses unless its heartbeat renews it. An outage of the store keeps every process from renewing, so one that finds a lease lapsed gives it a last call, about a heartbeat long, in which its owner renews it as usual. One that finds the last call lapsed ends the lease, so its owner can't renew it, removes its members and views, then the ended lease (`store/lease.ts`); several may do so at once. A member hosts while its lease's cell is there, lapsed or not, as reads and commits judge it: only its end takes it out of the room. |
| host | the hidden member whose id is the incarnation's, which `Room.host()` runs on one server at a time (`store/host.ts`, `lifecycle/RoomHost.ts`). It joins with its first run and stays until the room closes. Each run (`HostRun`) has a room handle and a claim of its own: a cell that every write through that handle requires, and that goes in the step that hands the host to another run, so a former run is refused. A private message to the host names the claim of the run it is for. |
| part | something a package keeps in a room by a name, beside its people, such as a doc of `@telefunc/yjs` (`lifecycle/RoomPart.ts`): a lane of its own, and one server at a time that hosts it, one record per name (`store/part.ts`). Closing it waits for the current host to leave or the close deadline to pass. It never waits for previous hosts. While any is open here, the server keeps the room open as a page's view does. Its lane brings what it missed once the server is back, as the others do; where that is gone, the part ends here. No app or page sees any of it. |
| slot | what one server at a time hosts, the room's host or a part, as one that stands by for it sees it (`lifecycle/HostSlot.ts`). |
| roster | the members as the authority lists them, read to correct a view that drifted (`store/roster.ts`, `RosterStream`). |
| page | one tab's Room ends in a process: its views' and participants' stubs (`PageIndex`). An end is at the page of the response that returned it, which core names by the session the page's client sends with every call (`context.page`), so one page holds the ends of all its calls and connections; a request that names no session is a page of its own. Each server-side room is its own page. No end of a page gets back the messages of a participant it holds that joined with `selfDelivery: false`, and a removal closes the views of each page that held the removed participant and holds no other one of the room. A delivery asks the page as it is then, so what such a participant published before the response that placed it reaches the page's other ends only if it arrives first: on one server it does, through Redis, Postgres or another Durable Object it may not. |
| demand | who receives a member's track. Each process tells on the demand lane what each page here receives and who is at it (`PageIndex`), and the member's owner tells the member the people named and, by its token, each page with nobody to name (`RoomDemand`, `DemandExchange`, `GossipOutbox`); the member's side counts them. |
| horizon | `ROOM_HORIZON_MS`, how long Room waits for a lane to be ready, a delivery handoff or a lost lane's read. |
| plane | what Room's server code calls instead of the driver: its writes' orderings checked, its subscriptions shared (`backend/RoomPlane.ts`). The **kit** is the lane keys and page sizes a driver is built with. |
| mirror / rewind | a client's copy of a participant's meta (`metaMirrors`); a failover that resets meta seqs (`MetaRewinds`). |

### On Cloudflare

| Term | Meaning |
| --- | --- |
| session and server | a session Durable Object hosts a page's channels. Each run of that object is a server with a new name. |
| connection | the WebSocket that keeps a server subscribed to a room or broadcast key. The authority can sleep with it open (`ServerConnection.ts`, `ConnectedServers.ts`). |
| link | the ordered path for calls and deliveries. An idle link can close while the subscription stays in place. |
| scope | what the server takes over a connection, such as one key's text or one track in a room incarnation. |
| place | a message's position in one run of the authority. A sender number identifies the same publish even if a retry gets another place. |
| gap and mark | a gap means the authority can't supply everything the server missed. A mark records in SQLite that a session missed data. It survives a restart even when the messages in memory are gone (`KeptMessages.ts`, `MissedMarks.ts`). |

When a connection breaks, the authority asks the session whether the server still runs and waits for it to reconnect.
The room's alarm asks again if the server hasn't returned or the session hasn't answered. If the server is gone,
the room finds its leases by server name and removes their members and views in one transaction (`cloudflare/RoomServers.ts`).

## Implementing a backend

A backend serves Room's plane with a `RoomDriver` (`backend/contract.ts`, whose JSDoc defines each name below;
`MemoryRoomDriver.ts` is the shortest driver to read). Each of these writes is one atomic step at the authority: what it
checks and what it applies hold together, with no other call in between. A step whose check fails applies nothing,
and returns the refusal its result type names (`conflict`, `stale-incarnation` or `stale-cell`).

- `compareExchangeHead()` writes the head and counts `counts` in its `currentInc`, if the stored head is what
  `expected` names.
- `compareExchangeCells()` applies the mutations and the counts, if the head's open incarnation is `inc` and each
  expected cell is at its version (`null`: still absent).
- `runOperation()` applies the writes its plan recorded (`OperationTx`) and takes the seq of its control commit, if
  it has one, while the head's open incarnation is `inc`. Redis and Postgres validate the cells read by the plan in the same step.
  Redis also checks each dropped member's lanes. Postgres detaches them at write time.
- `commitLane()` takes the lane's next seq, keeps the retained frame, and hands the frame to the lane's subscriptions
  in seq order, if the head's open incarnation is `inc`, or, with `closingLease`, the commit is a control commit and
  the head is closing under that lease. Each cell of `required` must hold too: there, and with its `beside`, its
  reference's target there (`RequiredCells`).
- A cell written with `lapsesInMs` lapses that long after the write, by the authority's clock. It stays there: a read
  lists it among `lapsed`, and a plan sees it through `tx.lapsed()`. Room's leases are such cells, so the store, not
  Room, judges when one lapsed.
- `checkIn()` is a server's one call at each heartbeat, and as its control lane starts to deliver: at one authority
  time it writes the cell the server keeps, its lease, again while that is there, and answers the head, the cells asked
  for, the lapsed keys under a prefix and the control lane's last seq (`store/checkIn.ts`). A driver whose operations
  plan outside the step writes the kept cell at a new version, so a plan that read it lapsed plans again. Each check-in
  brings the server's view up to date and gives a lapsed lease its last call or ends it. Only a heartbeat's also pushes
  out the lapse of a held room's head, or closes a room nothing holds any longer (`RoomHeartbeat.checkIn()`), where the
  backend doesn't close unheld rooms itself.
- `maxMessageBytes` is the largest message a lane carries, which a package that keeps a part in a room asks for.
- `checkInMs` is how often a server checks in, and the leases' times follow it (`server/common/liveness.ts`). It is short
  where only a missed check-in tells that a server is gone, and half an hour on Cloudflare, whose connections tell it.
- `signs` is for a backend that isn't told when a server is gone: each server that runs a host shows one sign of life
  for all its rooms, and those standing by watch for it (`src/backend/SignRounds.ts`). It is a guess, which only starts
  a takeover: the store still decides who hosts. Without it, a takeover waits for the end of the lease, which on Cloudflare the room's
  object ends once it knows that the server is gone.
- `directoryPut()` writes one room's entry, with its tag and when it is due, at a new version: no put of any room
  wrote it before. A list, a due read and `directoryGet()` read an entry with its version, and `directoryDelete()`
  deletes it only while it is at the version given, so a repair from an earlier read deletes nothing a put wrote
  since, as a create's put after its head exchange. Redis writes the version into the entry, which its delete script
  compares in the directory's slot. On Cloudflare a room's authority writes its entry with the head's exchange
  instead, as its head lists it, at a new version each time, and the two send it to its region's directory, which
  lists it with that version; a delete sends it again only once the authority moved past the version given. In memory
  the heads are the listing: a room is listed while its live head names an incarnation, at a new version at each put
  and each turn that names another, and the two only schedule its due check.

The other calls are each atomic only on their own. A cell read, and each page of `readCellPages()`, is taken at once,
but nothing holds between two of them. `subscribe()` delivers each lane's commits in seq order from when it confirms; a
frame retained before that is read with `readRetained()`. The presence lane gets relays as they come, unordered:
presence changes no Room state and creates no retained frame or replay history. The transport may temporarily
store a copy for live delivery. If `relay()` rejects, Room relays the members' current presence again about a second after a failed relay, until one arrives or the
room closes. `dropIncarnation()` returns quietly for an incarnation already dropped, because a close, a create and the
directory's due check can each drop one that was left over. In memory the head's exchange ends the incarnation it stops
naming. In every store a drop leaves what a live head names, as its caller may have read the head before a turn that
named it: Redis checks the head in each page's script. An inbox or control commit's `delivery`, its handoff to the
subscriptions, settles after the step, outside it.

**When a server comes back.** If one lane drops, the replica holds messages from all lanes. Redis and Postgres replay each lane
in order. Once all lanes are back, the replica checks whether it needs a fresh roster. It merges any changes since
the read, announces senders before their messages and departures after their last message, then shows pages the
updated roster. If a reliable message is gone for good, this server closes its views and releases the host. Other
servers can keep the room open.

**Redis's operation packet.** `OPERATION_LUA` (`redis/src/commands/commands.ts`) takes a number of KEYS and ARGV that depends on
the operation. `operation.invoke()` in the same file alone lays them out past the script's fixed KEYS: the plan it sends
(`OperationPacket`) gives the script the index of each entry's KEYS and ARGV. The lane commit's own KEYS and ARGV, which `commitLane()` and an operation share, can't drift: `COMMIT_KEYS`
and `COMMIT_ARGS` name each slot once, and both its script and `commitInvocation()` are built from them.

## The lane plan

`LanePlan` subscribes the fewest lanes that carry what this process's holders want, and no frame they don't. Text is
one semantic lane. A member's binary tracks come:
- on a lane per (member, track), for the tracks a holder here names of that member alone;
- on the member's every-track lane, while a holder here wants all of its tracks, or names more than
  `ROOM_MEMBER_NAMED_LANES_MAX` of them;
- on a track's every-member lane, for a track a holder here names of every member. Once those tracks outnumber both
  `ROOM_MEMBER_NAMED_LANES_MAX` and the members, they come on the members' every-track lanes instead, until the members
  are twice as many as the tracks.

The plan is three parts, each using only the one before it:
- **The choice** (`shapeOf()`, `servesByAll()` and `nextByMember()` in `LanePlan.ts`): which lane shape serves each
  (member, track), from the holders' wants, the membership and the two rules above.
- **The switch** (`BinaryLanes`): the binary subscriptions of each shape. A subscription delivers only what is published
  after it confirms, so a pair whose shape changes keeps its old lane until the new one delivers, and a fan-in lane also
  stays while one of the other kind is establishing (`Establishing`), so a switch loses no frame. Each switch returns
  what then delivers the pair, member or track it switched. During the overlap a frame comes on both lanes with one
  order, and the holder keeps it once (`ReplayGate.admitBinary()`, per (member, track)).
- **The pass** (`LanePlan`): the changes queue, and one pass at a time plans them, in `ROOM_PLAN_SLICE_MS` slices, then
  tells the demand from the choice and from what each switch returned. `BinaryLanes` never calls the plan: each round
  starts by taking what the lanes' readiness and switches replanned (`takeReplans()`).

**Why not one every-track lane per wanted member, filtered here.** Measured on the memory driver, 50 members each
publishing 10 frames of 256 bytes on each of 4 tracks (2000 frames), with one handle here listening (counting the
driver's subscriptions and the binary frames it delivers to this process):

| the handle listens to | lanes opened | frames delivered here | one every-track lane per member |
|---|---|---|---|
| one track of every member | 1 every-member lane | 500 | 50 lanes, 2000 frames |
| one track of 5 members | 5 (member, track) lanes | 50 | 5 lanes, 200 frames |
| every track of 5 members | 5 every-track lanes | 200 | 5 lanes, 200 frames |

The simpler plan delivers every track of each member it covers, 4 times the frames here at 4 equal tracks, and more
when the unwanted tracks are video. On Redis each frame is a Pub/Sub message to this process, and on Cloudflare a
delivery to its session's Durable Object. It also opens 50 subscriptions where one does.

**The thresholds, measured.** Measured on the memory driver, with the members joined on another server's lease, so only
the view's lanes are counted. The binary subscriptions opened and closed:

| what changes | where the plan switches | subscribes and unsubscribes |
|---|---|---|
| tracks named of every member, 10 members, rising to 60, then falling | every-track lanes at 17 tracks, back at 16 | 26, 26 |
| the same, 20 members | at 21, back at 16 | 40, 36 |
| the same, 40 members | at 41, back at 20 | 80, 60 |
| 20 members, the tracks hovering between 20 and 21, ten times | once, at the first 21 | 40, then 0 per cycle |
| one member's named tracks hovering between 16 and 17, ten times | each time: 16 named lanes, or its every-track lane | 34 per cycle |

The `byMember` band holds: at 40 members the plan switches at 41 tracks and back only at 20, and a want set hovering
inside the band switches nothing. `ROOM_MEMBER_NAMED_LANES_MAX` has no band: a member whose named tracks hover at the
limit switches its lanes on every change.

The same run timed a want change's pass until the lanes it opened are ready. The times below are one dev machine's,
and depend on it. One track of every member plans only that track's every-member lane: 0.2 ms
at 1,000, 10,000 and 100,000 members. Every track of every member plans each member: about 10 ms at 1,000 members and
90 ms at 10,000, in slices, the longest the event loop waited being 12–15 ms against the 10 ms `ROOM_PLAN_SLICE_MS`.
