## v1.55.1-legion.46

This fork release is v1.55.1-legion.45 in which a transaction names each text that it
changed. No wire format changes.

### A text that lost a character counts as changed

An item names its right neighbour by a clock. An update can name the second half of an
emoji in another text there. No editor writes such an update, but a client can. Yjs and
this library then cut that emoji in two, so the other text reads U+FFFD twice in its
place. `ChangedTypes` did not name that text, so a server that reads only the changed
texts again kept its old content. It names the text now.

## v1.55.1-legion.45

This fork release is v1.55.1-legion.44 with a read of a text's open marks, and a check for
an update that only waits. No wire format changes.

### An apply check can read the marks that stand open at an item

`ApplyView.MarksBefore` walks left from an item to the nearest content, and visits the
format marks that it passes and that are open at the item, nearest first. Each item that
it passes counts against what the apply may scan. Its answer is false where that ends
before the walk does.

### An update that only waits can have a check

The apply check is not called for an update that changes nothing, also not where its
structs wait in the guarded queue. `Doc.SetWaitingCheck` sets a check for such an update.
It can refuse it, as the apply check refuses an update that changes the document.

## v1.55.1-legion.44

This fork release is v1.55.1-legion.43 in which the list of what a transaction deletes is
copied less often, and a reader of an update's items. No wire format changes.

### A server can read what waits

An item that an update brings can wait in a document for another item that has not
arrived. The apply check sees it only once it lands, so a server that wants to know
earlier what waits had to decode the update itself.

`EachItemInUpdateV1` does that. It gives a callback each item that the update carries, one
at a time, and needs no document. It uses the decoder of an apply: it refuses what an
apply refuses to read, and leaves out the structs that an apply leaves out. An item that
follows another names its neighbour and not its key, so `Key` is empty there.

### The deletions of a commit are copied less often

A document with `SetCommitFacts` keeps what each transaction deletes until the
transaction's note has read it. That was one list, which was copied each time it grew. It
is a list of blocks of at most 256 deletions now, and no block is copied.

## v1.55.1-legion.43

This fork release is v1.55.1-legion.42 with the memory that a document takes as a number.
No wire format changes.

### A document says what memory it takes

A server that holds many documents must know what each of them takes, so that it can
close one before its memory is full. The size of the stored document does not say it: a
document of short runs takes many times what one long text of the same size takes.

`Doc.HeldBytes` answers it. It reads each struct once, under the document's read lock. It
is the most that the document can take, and close to what it takes.

`UpdateHeldBytes` answers, before an update is applied, what the update can add. Its sum
over all updates of a document is the most that they add together, but for the parts of
texts and lists that cuts copy.

`Doc.CutBytes` answers the most that such cuts can add to the document as it is now. So a
server counts a document once with `HeldBytes` and `CutBytes`, and adds `UpdateHeldBytes`
and the length of each update since. That covers the document until the server counts it
again.

### Merges and cuts check their result

`MergeUpdatesV1`, `MergeUpdatesV2` and `CutUpdateV1` now check their result before they
return it. A result that the decoder would refuse is an error that wraps
`ErrInvalidUpdate`.

## v1.55.1-legion.42

This fork release is v1.55.1-legion.41 in which a deletion in many places moves the
structs of a client once. No API or wire format changes.

### A deletion in many places costs what its places cost

A deletion that begins or ends inside a struct splits it, and the new half takes a place
in its client's list. All new halves of one client enter the list in one pass now, and no
longer one by one.

`ApplyBudget.Split` counts that pass once for each client, so a document with a budget
takes such a deletion where it refused it before. `ApplyReport.Split` and the estimate for
parked deletions count the same way. A split that an inserted struct makes counts as
before.

### A drain keeps one copy of each parked struct

A drain of the pending queue keeps a copy of each parked struct until it ends, so that it
can be taken back. It kept another copy for each later split of the struct, and no longer
does.

## v1.55.1-legion.41

This fork release is v1.55.1-legion.40 in which a cluster relay frees the updates that it
has sent. No API or wire format changes.

### A relay's queue frees what it has sent

Each open room has a queue of the updates that its relay still has to send. The queue kept
an update that it had given out until a later one took its place, so a quiet room could
hold its last large edits until it closed. The queue frees an update now when it leaves:
sent alone, sent merged with others, sent after a merge failed, or dropped. The WebSocket
server, the client and the Redis relay share this queue.

## v1.55.1-legion.40

This fork release is v1.55.1-legion.39 in which a judged apply of a large update holds
less memory, with fixes to how parked deletions are given up. No wire format changes.

### A judged apply keeps one short list of what it integrated

A document with an apply check notes each struct that an update brings.
`Doc.SetCommitFacts` and `Doc.SetStagedReplay` each noted them again. There is one
list now, and an `InsertedItem` is made when one is asked for. What a check or a
commit note reads is the same.

`ApplyView.Inserted` therefore makes its slice for each call. A check that asks for
the items of a parent more than once, or of a parent that can have very many, can use
the new `ApplyView.InsertedUnder`, which visits them one at a time.

### A panic in a budget callback loses nothing that waits

A panic in `ApplyBudget.GivenUp` is raised once the transaction has committed and the
lock is released, so the deletions that the drain kept stand. After a panic in
`ApplyBudget.HeldMessages`, each message of the landing still waits.

### A panic in a commit no longer leaves the document locked

A panic in the garbage collection or in the encode of a commit, such as one for a value
that JSON cannot hold, kept the document locked for good. It is raised now once the lock
is released. No observer and no format cleanup runs for that commit. An update log holds
it as `Unobserved`, with no update, so its reader learns that the document holds a change
that it cannot have.

Under `Server.AnswerOnceStored`, such a commit counts as one that no store holds, so each
answer after it is 0.

### The rest of a struct that the document holds in part

An update can bring a struct of which the document holds the first part already. Its rest
goes under the parent of that part now, as in each document that reads the encoded state.
It went under the parent that the update named before. `v1.55.1-legion.37.1` has this fix
too.

### Which allowed roots a struct that waited is checked against

A document with `WithAllowedRoots` checks a struct that waited against the roots that its
own sender may write, also where a part of it landed earlier, and in a clone of the
document. The check comes before the struct enters a list, so a struct that is refused is
in none.

The form in which guarded structs are stored holds no such list. A struct that
`Doc.ApplyGuardedUpdateV1` restores is checked only against the roots that hold for the
landing that takes it in.

### An `IDSet` that holds the last clock

`IDSet.Has` finds an ID in a range that ends at the last clock, and `IDSet.Add` joins such a
range with its neighbours. `Has` missed it before, and `Add` could lose it.

### Which parked deletions are given up

The estimate counts each split at the place where it is made. The end of a range counted
the splits of the parts behind it too, so deletions within the budget could be given up.
The estimate is never higher than before, so a budget that you set keeps at least as many
deletions. Where every deletion that has an owner is given up, the rest is
applied as it is without owners, and is no delete step.

## v1.55.1-legion.39

This fork release is v1.55.1-legion.38 with a bound on more of what one update can
make a document do. No wire format changes.

### A split reads the nearer part of its text

A split of a text finds its place by counting UTF-16 code units. It counts from the
nearer end now, so the splits of one text together read far less than its length for
each of them, whatever their order. What a split gives is the same, also inside a
surrogate pair.

### `ApplyBudget.Split` counts the structs that a split moves

A document keeps each client's structs in one list, and a split puts its right half
into that list. The split counts as one more for each 512 structs that come after it
there. An owner whose budget is close to what its updates need must raise it. Parked
deletions that an update releases are given up by an estimate of that count, which is
never lower.

### A landing past its scan budget is refused for good

A guarded message whose landing passes the allowance of `WithIntegrateScanBudget` is
refused and reported to `Doc.OnGuardedRefused`, as one past its `ApplyBudget` is. It
stayed in the queue before. The bound of `WithMaxIntegrateScan` does the same. A
landing offers everything that is ready, and all of it is refused with what it
contains, whoever sent it, unless `ApplyBudget.HeldMessages` names the messages that
then land one at a time.

## v1.55.1-legion.38

This fork release is v1.55.1-legion.37 with staged replay and fixes to the guarded
queue. It also holds the changes of v1.55.1-legion.34 and v1.55.1-legion.35, which
v1.55.1-legion.36 and v1.55.1-legion.37 do not.

### Replay a frame that repeats waiting messages

`Doc.SetStagedReplay` changes how a judged frame that repeats structs of the
guarded queue is applied. Those structs keep the bytes that arrived first and stay
their own message's. Only the rest of the frame is the sender's new content. Where
that has no room in the queue, the frame goes in by several commits, each with its
own check. It needs `Doc.SetGuardedParking`, and nil turns it off.

An apply that leaves some of the frame out returns a `PartialApplyError`. Do not
acknowledge such a frame: its sender must send the rest again. The callback returns
what the caller has stored of messages that are not complete (`OwedPart`), and
`ApplyView.FramePart` and `ApplyView.FrameRest` tell a check or a commit note which
part it is of and what is left to store.

### Try a failed landing again when the client reconnects

A guarded message whose landing check fails stays in the queue, although the
document has all that it depends on. `Doc.SetGuardedRetry`, on a document that
uses `Doc.SetStagedReplay`, sets a callback that is asked when a frame repeats
such a message. The rest of the frame may have room, have none, or wait in the
queue already. If the callback answers true, every waiting message that has all it
depends on is offered once before the frame is applied, not only those that the
frame repeats. The landing keeps its own check and commit.

The library does not remember a retry that did not help. Answer true once for each
connection and `progress` value, or each repeat of the frame costs a check. If the
landing's check panics, so does the apply. Nothing of the frame is applied then,
not even what could have committed or waited without the retry.

### Read what committed before a panic

`crdt.ApplyUpdateV1OutcomeInto` is `ApplyUpdateV1Outcome` that reports into a value
the caller holds. When a document callback panics, the panic goes on, and the value
has what had committed. A server with `Server.OnPeerUpdate` uses it: after such a
panic a peer is answered that its update is saved only where the room holds all of
it. Otherwise the peer is closed with 4205, and the room's other peers are sent
only the part that had committed.

### What has landed leaves the waiting queue's memory

A page's structs that wait stay in a list for each client. When the first
of them landed or were refused, those behind kept the whole list, with all of
its content, until they left too. The list now gets memory of its own when
it waits again. A struct that landed in part keeps all of its content until its
last clock has landed.

### `ApplyBudget.Split` bounds what splits write

`ApplyBudget.Split` counts a split by what it writes. Most count as one. A split
inside a surrogate pair writes U+FFFD on both sides, as in Yjs, and so both halves
of its text: it counts as one more for each 128 bytes of that text. An update past
its budget is refused and taken back, as before.

Parked deletions keep to the same budget. Where those that an update releases could
pass it, the ones that would split a struct are given up: they wait no longer, and
the update stands. `ApplyBudget.GivenUp` is told which clocks they covered. The sum
takes each split of a text that is not ASCII as one inside a surrogate pair, and it
counts the splits between two owners of `Doc.SetDeleteOwners` too. Where the
update has no budget of its own, `Doc.SetApplyBudget`'s callback is asked for one with
an origin of an unexported type. A document without `ApplyBudget` has no such bound.

A guarded landing past its budget is refused for good and reported to
`Doc.OnGuardedRefused`. A landing offers everything that is ready at once, so set
`ApplyBudget.HeldMessages` to name the messages in it. Each then lands alone, in a
transaction with a budget of its own, and only one that passes it alone is refused.

### A refused update gives its memory back

A document that refuses an update gives back the room that it made for it, also where
the update waited and was refused as it landed. Two things stay: a root type that a
waiting struct named, and the room in a map where fewer entries went than are left.

## v1.55.1-legion.37

This fork release is v1.55.1-legion.36 with fixes to what a document keeps
in memory. There are no wire format changes. `ContentString`, `ContentAny` and
`ContentJSON` have a new field that records what their memory holds. So two
with the same content can differ under `reflect.DeepEqual`: compare `Str` or
`Vals`. A literal of `ContentAny` or `ContentJSON` must name its field. Like
it, this release does not hold the changes of v1.55.1-legion.34 and
v1.55.1-legion.35.

### A part of a split holds little beside itself

When a document splits a text, both halves stayed in the memory of the
whole text. When it splits an array, the front half stayed in the memory
of the whole array. A deletion that takes most of a text or an array
splits it, so the little that it left could keep all of the rest.

A split now gives the smaller half memory of its own. The larger half
stays where it is until the parts taken from that memory outweigh it, and
then moves too. So a part holds about twice its own size at most. Cutting
content at each of its clocks copies about its length in all from the front
or the back, and a little more where the cuts halve it.

There are two exceptions, both as before. A cut inside a surrogate pair
writes both halves of the text anew. The texts, map keys and root names that
came in one V2 update share one string, which stays as long as one of them
does.

### A binary value holds its own bytes

A binary value inside an array, a map entry or an attribute was a slice of
the update it came in, which stayed in memory as long as the value. The
value now has bytes of its own.

### A map holds room for its own entries

A map inside an array, a map entry or an attribute was made with room for
each key that the update counted. When a key repeated, the room of the other
times stayed for as long as the map. Such a map now moves to one of its own
size.

### A list of structs gives up its empty slots

A client's list of structs kept a slot for each struct that an update
brought or cut, also after those structs joined into one or the document
took the update back. A list of more than 16 slots now moves to a smaller
array once it fills less than a quarter.

## v1.55.1-legion.36

### A peer that holds part of a document gets the rest in one message

The server answers a SyncStep1 whose state vector is empty in frames of at
most 64 KiB, as before. It answers any other SyncStep1 with one SyncStep2.

An editor bound to a returning peer's document reads it after each message.
Between two frames it saw changes half made: y-prosemirror deleted an element
whose child was in the next frame, Yjs deleted a format whose text was, and
the peer sent both back as edits. One message is one transaction for the
receiver, so the editor sees the change whole.

One message can be as long as everything the peer missed, and a browser
applies it in one task. `Server.PeerWriteQueueBytes` bounds it as it bounds
every queued message: it queues the message that reaches the bound, and closes
the peer at the next one while that much still waits.

This release is v1.55.1-legion.33 with this one change. It does not hold the
changes of v1.55.1-legion.34 and v1.55.1-legion.35.

## v1.55.1-legion.35

Use `Server.LookupRoom` to capture a room by identity, even while it is
loading. `RoomHandle.Doc` returns its document only after a successful
load. `RoomHandle.Close` honors its context without taking the document
lock. To keep the room resident while deciding whether to close it, use
`RoomHandle.WithHold`; `RoomHold.Close` discounts only that hold. A hold
ends when its callback returns or its context ends.

`RoomHandle.BroadcastUpdate` sends an already-applied update to the
captured room's peers without applying it again. It may stop waiting for
readiness when its context ends. Once the room is ready, cancellation
does not discard the update. Neither close nor broadcast acts on a
replacement with the same name.

## v1.55.1-legion.34

### Cancel waits in room closes and broadcasts

Set `Server.CancelRoomCloseWaits` before serving to make
`CloseRoomContext` and `CloseRoomWithinContext` return when the caller's
context ends, even while a peer or persistence is busy. Cancellation
before removal leaves the room in the server; peers already closed stay
closed. If removal already happened, the old room finishes its
persistence drain and unload separately. The default close behavior
is unchanged.

`BroadcastUpdate` also returns if its context ends while it waits for a
room to load. It does not cancel the shared load.

## v1.55.1-legion.33

### Give the room an already-decoded document

A WebSocket persistence adapter can implement
`PersistenceAdapterLoadDocument` to transfer a decoded document to a new
room. After the transfer, no other owner may read or write that document.
The server applies its pending update limits and runs `OnLoadDocument`
before the room becomes ready. Returning `nil` uses the same byte-load
path as before; an error fails the load and leaves it open to retry.

## v1.55.1-legion.32

### Read XML child identity and deletion state

`YXmlFragment.EachChildItem` visits each stored item once, including a
merged run of deleted children. `YXmlFragment.ChildrenHolding` returns
the children that contain the queried items and reuses answers for
shared ancestors. A query for the second clock of a deleted run returns
that clock, not the full run. The caller must prevent concurrent
document writes during either read.

`Transaction.DeleteSet` and `ApplyView.DeleteSet` read deletion state
under the lock the caller already holds. `EncodeStateVector` encodes a
state vector read in that scope. This release does not change the wire
format or the existing document-level reads.

## v1.55.1-legion.31

### AnswerOnceStored skips the room's unused snapshot

The provider uses its room log to number commits before answering a peer.
The log now holds only the updates, so the first commit after a room loads
does not encode the whole document for that log. The provider still waits
for the same commits to be stored before it answers. There is no wire format
change.

Other callers can use `crdt.Doc.OpenUpdateLogWithoutBase` when they only
need the updates. `Reset` preserves that choice. `OpenUpdateLog` continues
to record the snapshot a reader needs to rebuild the document.

## v1.55.1-legion.30

This fork release is v1.55.1-legion.28 with one opt-in `provider/websocket`
field, `ConnectionConfig.AuthenticatedStateless`. There are no wire format
changes, and a server that does not set it behaves exactly as before. The
library code is v1.55.1-legion.29's, described below; this release adds
tests of it.

### What the field orders

With the field set in a token answer, the server sends the peer one
Stateless message carrying it right after the Authenticated message, in the
same write, so no frame the server sends the peer comes between the two.
The field orders only that frame. The room's state and room broadcasts can
still reach the peer before Authenticated, as without the field: a token
answer is not a gate on what the peer reads before it.

### The tests this release adds

A peer whose write queue or byte budget cannot take both messages is closed
as for any frame that does not fit, and nothing is queued after
Authenticated. An `OnPeerSend` hook that holds the pair holds both frames,
and they go out together, in order, on its release. An answer from
`OnTokenAuthContext` sends the pair as one from `OnTokenAuth` does. A
payload with several invalid UTF-8 runs arrives with each run as one U+FFFD.
When only `Authorize` sets the field, the connect frames are the frames sent
without it.

## v1.55.1-legion.29

This fork release is v1.55.1-legion.28 with one opt-in `provider/websocket`
field. There are no wire format changes, and a server that does not set it
behaves exactly as before.

### A Stateless message can come with Authenticated

A server that answers a peer's in-band token with `OnTokenAuth` or
`OnTokenAuthContext` could send nothing with the Authenticated message, and
a message it sent later could reach the peer after a room broadcast, so the
peer could act on the room before it read that message.

With `ConnectionConfig.AuthenticatedStateless` set in the token answer, the
server sends the peer one Stateless (tag 5) message whose payload is the
field's value, right after the Authenticated message and in the same write,
so no other frame the server sends the peer comes between them: a client
can read it as the frame that follows Authenticated. This holds for a
read-only answer as for a read-write one. A PermissionDenied is never
followed by it, and invalid UTF-8 in the field is replaced with U+FFFD, as
in the Authenticated message. The message is one more frame in the peer's
write queue, and counts against `PeerWriteQueueBytes` with the Authenticated
message. With `Server.OnPeerSend` set, the two are offered as one
`PeerSendAuth` message, which goes ahead of held messages as the
Authenticated message alone does.

Only a token answer sends the message, and the `ConnectionConfig` that a
token answer returns replaces the connection's: a token answer without the
field sends none, whatever `Authorize` or an earlier token answer set.

## v1.55.1-legion.28

This fork release is v1.55.1-legion.27 with one `provider/websocket` fix.
There are no wire format changes, and a server that does not set
`Server.OnPeerSend` behaves exactly as before.

### A refused peer that holds messages reads the refusal's message

`PeerClose.Stateless` is the message a server sends a peer whose update
`OnPeerUpdate` refuses, before the refusal's SyncStatus(0) and close. With
`Server.OnPeerSend` set, a message for a peer that holds messages keeps its
place behind them unless it is awareness, a Pong or an Auth answer, and the
refusal's close drops every held message unsent. The refusal's message was
offered as a plain Stateless message, so a peer that held a message when its
update was refused lost the refusal's message with them and read the close
alone.

The message is now offered as the new kind `PeerSendRefusal` and, when the
hook lets it go and the queue has room for it and the close, goes ahead of
the held messages. The close drops messages still held when it is decided,
the refusal's own SyncStatus(0) among them. A hook that holds the message on
a wait loses it at the close with the rest. If the peer has reached its byte
budget, or the queue cannot hold both the message and the close, the close
takes precedence. Only the refusal path offers `PeerSendRefusal`: a relayed
BroadcastStateless and every other Stateless message stay `PeerSendOther`
and keep their place behind held messages.

## v1.55.1-legion.27

This fork release is v1.55.1-legion.26 with one opt-in `provider/websocket`
field. A server that does not set it sends exactly the frames it sent
before.

### A Stateless message marks where the answer to a SyncStep1 starts

A server answers a peer's SyncStep1 with the room's state cut into frames of
at most 64 KiB: Updates, and then a SyncStep2. The peer is in the room from
its upgrade on, so an update of another peer that the room relays to it can
arrive after the peer's SyncStep1 and before the first frame of the answer,
and a client cannot tell that Update from a part of the answer.

With `Server.StateAnswerStateless` set, every answer to a SyncStep1 starts
with one Stateless (tag 5) message whose payload is the field's value. The
server queues it in the same write as the answer's frames, so no other frame
comes between it and the answer's first frame, and it never sends it without
the answer: a refused answer, or a SyncStep1 that cannot be answered, sends
neither. A client that reads the answer as one series can start the series
at that message. A client that does not look for it receives one more
Stateless message before each answer; this module's `provider/client`
drops it.

The payload must differ from every other Stateless payload the server's
clients read, `PeerClose.Stateless` included. The server does not relay a
peer's BroadcastStateless whose payload equals the field, so no peer can
send the message to another; `OnStateless` still receives it. The message is
one more frame of each answer in the peer's write queue, and counts against
`PeerWriteQueueBytes` with the answer.

## v1.55.1-legion.26

This fork release is v1.55.1-legion.25 with one opt-in `provider/websocket`
field. There are no wire format changes, and a server that does not set it
behaves exactly as before.

### A read-only peer that keeps its awareness

`ConnectionConfig.ReadOnly` drops a peer's sync updates and also its
awareness updates, each of which gets an empty response, so a viewer's
presence and cursor reach nobody. `ConnectionConfig.AwarenessWhileReadOnly`
applies only while `ReadOnly` is set: the peer's awareness updates are then
applied and relayed as a read-write peer's are, under the same caps, and its
clients are removed when it leaves. Its sync updates are still dropped and
answered as before. Like a read-write peer, such a viewer can also update or
remove the presence of another connection's clients. A read-only connection
to @hocuspocus/server shares awareness the same way. `Authorize` sets the
field at the upgrade; the `ConnectionConfig` that `OnTokenAuth` or
`OnTokenAuthContext` returns replaces it, so a token answer without it turns
it off.

## v1.55.1-legion.25

This fork release is v1.55.1-legion.24 with two fixes for a commit whose
observer events cannot be built. There are no wire format changes.

### A type whose observer event cannot be built skips only its own observers

A panic while one type built its observer event (its `prepareFire`) dropped
every observer of a commit the document kept, `OnUpdate` included, so a
server neither stored nor relayed that commit. Each type's event is now
built under its own recover: that type's observers and its format cleanup
are skipped, every other observer fires, and the panic reaches the caller
afterwards, the last one when several types fail. This ports
reearth/ygo#448, merged upstream as 7022456e. Under `AnswerOnceStored` such
a commit is now stored, and the room's answers go on as before.

### AnswerOnceStored after a commit whose observer events could not be built

A commit whose observer events could not be built at all (a panic outside
any type's `prepareFire`, which `Transact` raises once the document is
unlocked) still changes the document, but no observer runs for it,
`OnUpdate` included, so the room's persistence never stores it. Under
`AnswerOnceStored` the room waited for that store, and its peers got no
`SyncStatus` again. The document's update log now marks such a commit
(`crdt.LoggedUpdate.Unobserved`), and the room settles it at once, as not
stored: every answer whose verdict the room instance reads after that, when
the answer is decided or as it goes out, is 0, as after a store that failed,
until the room is loaded again.

## v1.55.1-legion.24

This fork release is v1.55.1-legion.23 with one fix. There are no wire
format changes.

### AnswerOnceStored answers a frame that only parks, and every frame after it

Under `AnswerOnceStored`, a frame whose apply only parked structs or
deletions (they wait for content the room lacks) stopped the room's
answers: that frame and every later frame of the room got no `SyncStatus`.
The document logs such a commit with an update that carries no change, and
calls no `OnUpdate` observer for it, so the room's persistence never stores
it; the answers numbered it anyway and waited for its store. A logged commit
whose update carries no struct and no deletion is no longer numbered. The
frame that only parked is answered as a frame that commits nothing is: at
once when no store is running, else with the verdict of the newest store
still running. A frame after it waits for its own store, as before.

## v1.55.1-legion.23

This fork release is v1.55.1-legion.22 with two fixes. There are no wire
format changes.

### AnswerOnceStored waits for a commit whose observers have not run

`AnswerOnceStored` answers a frame 1 only once every commit the room made
before the answer was decided is stored. It numbered a commit's store in the
room's `OnUpdate` observer, which runs after the document is unlocked and
after observers an embedder registered before it. A frame that commits
nothing, such as a resend of what the room holds, decided in between, was
answered 1 before the store of the commit that put its content in the room.
Commits are now numbered from an update log the document appends to under
its lock (`crdt.UpdateLog`), in commit order, so the answer waits for that
store. An answer to such a frame can now wait for one more store than before.
The room keeps the log only while `AnswerOnceStored` is on, and the first
commit after the room loads also encodes the document's whole state once, as
the log's base.

### A close from any goroutine drops held messages at once

`Server.ClosePeer`, and the close a refusal sends once the answers owed
before it are out, now drop the messages `Server.OnPeerSend` holds for the
peer and uncharge their bytes at once, as every other close does. Before,
those messages were never sent either, but stayed held and charged until the
peer left.

## v1.55.1-legion.22

This fork release is v1.55.1-legion.21 plus one opt-in `provider/websocket`
server hook. There are no wire format changes, and a server that does not set
it behaves exactly as before. The members rebuilt on the fork's keyed CI
dispatch change nothing else.

### Holding a message to one peer

`Server.OnPeerSend` is asked about each message the server is about to queue
for one peer: the relay of another peer's update or awareness, the answer to
the peer's SyncStep1, `BroadcastUpdate`, the fan-out of `Apply` and of an
injected update, a SyncStatus, a Pong and every other message, but not the
frames a peer is sent on connect. `PeerSendInfo` names the room, its document,
the peer (as `PeerUpdateInfo.Origin` does), the connection's request context,
what the message carries (`PeerSendKind`), its length, and how many messages
the peer holds.

A non-nil wait holds the message in the peer's own ordered list, before its
write queue; once its wait and the wait of every message held before it are
closed, it moves into the queue whole, so held messages keep their order and
the server's one writer for the peer still writes every frame. A nil wait
queues the message now, ahead of held messages only for awareness, a Pong or
an Auth answer. Any other message for a peer that holds messages, a SyncStatus
included, keeps its place behind them, so a client still reads the answers in
the order of the frames they answer and can pair each SyncStatus with its
frame. The answer to a SyncStep1 is one message however many frames it is cut
into.

Held messages count against `PeerWriteQueueBytes` from the moment they are
held. A peer that closes, or is closed, drops what it holds, unsent. The hook
runs with the peer's write lock held, so it must return at once and must not
call into the server. A hook that panics is recovered and logged, and its peer
is closed with 4205 "Reset Connection", as for a refused peer update, with the
message and every held one dropped. A server that sets the hook refuses
`SlowPeerResync`, which writes the room's state to a slow peer past its write
queue.

## v1.55.1-legion.21

This fork release changes no library code and no wire format. It is
v1.55.1-legion.20 with two changes to the fork's own CI.
The CI workflow takes an optional `request_id` dispatch input; a dispatch
that sets it is titled `CI · <request_id>`, so a dispatcher that lost the
answer to its dispatch can find the run it started, and every other run keeps
its usual title.
`TestUnit_ApplyUpdate_ADeleteSetAllocatesInProportionToItsBytes` skips under
the race detector, where it took about 30 s of the `crdt` package's 120 s race
timeout; it still runs without the race detector, in the coverage job.

## v1.55.1-legion.20

Transaction bookkeeping retains small changed-key sets without a map and
creates event key maps only when observers need them.
The touched-type inventory still includes created and deleted types.
Ancestor visitation uses temporary marks under the document write lock,
cleared before observer callbacks or commit-time collection, including when
event construction panics.
Observer order, rollback, formatting cleanup and encoded updates are
unchanged.
Sequence-only types allocate no keyed-item index; the first keyed item
creates it when needed.
Guarded-apply scratch stays in optional remote-apply state, and a landing's
private drain-origin override uses a flag, so ordinary transactions do not
hold either payload.

## v1.55.1-legion.19

This fork release adds one opt-in `crdt` callback. There are no wire format
changes, and a document that does not set it behaves exactly as before.

### Counting the readiness checks of a state split

`Doc.SetSplitWorkReport` sets a callback that `SplitStateAsUpdateV1` calls
once per call with the readiness checks its splitter made: one for each struct
it placed, and one for each time a struct could not be placed yet. For a fixed
document state, receiver state vector and byte limit, the count is the same on
any machine and under any load, so a test or a server can bound the
splitter's readiness work by it, which is its attempts to place a struct,
without timing the cut. The count does not cover the rest of the work of
cutting a state into updates, encoding them or sending them. The callback runs
synchronously while the document's lock is held, right after the splitter
runs, also when that run returns an error; an error before the splitter runs
reports nothing. The callback must not call methods of the document. Setting
nil clears it. `Clone` and `ContentDoc.Copy` do not copy it, and
`SplitUpdateV1`, which has no document, reports nothing.

## v1.55.1-legion.18

This release retains every capability and the complete frozen member set
listed under v1.55.1-legion.17 below, with one replacement:
`rel/v1.55.1-judged-applies` replaces its ancestor
`rel/v1.55.1-transaction-reads`. The release has the same 21-parent shape.
There is no Yjs wire change. Documents and servers that do not enable the
new options keep their existing apply and delivery behavior.

### Judged applies and guarded parking

`Doc.SetJudgedOrigins` selects remote applies before they allocate a
rollback journal. Other origins use the unbounded path, including support
for moves and subdocuments. `ApplyView.Inserted(parent)` reports the items
the judged apply integrated directly under that parent, in integration
order, including empty new types. Each `InsertedItem` retains its public
`ID`, `Key`, `Content` and `Type` fields. `ApplyView.Deleted` reads a type's
deletion state without taking another lock.

`Doc.SetGuardedParking(true)` puts blocked structs from judged applies in a
separate queue. Ordinary applies and pending drains cannot integrate it.
V1/V2 state encodes, split state, clones, update-log bases,
`LoggedUpdate.Parked` and failed-apply landed bytes exclude it under both
`SetParkedOutOfState` settings. `LoggedUpdate.Guarded` reports newly
guarded bytes separately; `PendingStats.Guarded` counts them. They share
`MaxPendingItems` with ordinary pending structs. Deletions remain ordinary
pending deletions.

After supplying observers finish, only ready dependency-closed guarded
groups run in their own judged transaction with a `*GuardedLanding` origin,
so a still-blocked group spends none of the landing's apply budget. Each
queued struct keeps its original parking sender's allowed-roots
restrictions: a landing drops a struct those restrictions refuse, with its
containment descendants, as it drops one the check refuses. A
`*RefusedItemsError` rolls the landing back, removes its named items and
their containment descendants, and retries survivors once.
`Doc.OnGuardedRefused` reports dropped items outside the document lock. An
immediate page refusal still refuses that apply whole.
`Doc.ApplyGuardedUpdateV1` restores stored guarded content through the same
queue and landing. `GuardedLanding.Update` publishes the landing's committed
V1 diff before after-transaction observers run, reusing the commit encode.

After the guarded apply passes its check, the landing drains the ordinary
pending structs and deletions it unblocked in the same transaction. The
drain has its own apply decision: `SetJudgedOrigins` sees an internal drain
origin. A selector that recognizes only its page origins leaves the drain
unbounded, including moves and subdocuments parked by trusted applies.
Without a selector, the drain is judged by its own journal and check, with
`ApplyView.Drained` true. Refusing the drain takes it back while the guarded
landing stands; it neither drops guarded items nor retries the landing.
The first check and its `ApplyView.Inserted` see only guarded items.

A judged drain that is taken back, after a landing or after an ordinary
judged apply, gives back what it changed outside the document's lists. Each
target of a move it landed is held again by the move that held it when the
drain began, and each subdocument it attached or detached is linked,
registered and reported as before. The parked holder keeps the subdocument
its sender embedded, so the drain that later lands it attaches that document
once. Before this, a refused drain of a trusted move left the target held by
a move the document no longer held.

`GuardedLanding.Update`, `LoggedUpdate.Update`, `OnUpdate` and
`Doc.OnGuardedCommit` share the one committed V1 diff of the landing and
its drain. `Doc.OnGuardedCommit` observes landing commits only, outside the
lock and after `OnUpdate`. Other transactions neither snapshot nor encode
for it.

`CutUpdateV1` divides an update by `ClockRange` client-clock ranges and
splits structs at range boundaries. The kept update uses skips for cut
structs and retains the whole delete set. The cut update has no deletions.

### Release composition

- `PeerClose.Stateless` survives close-code and reason normalization.
  An immediate refusal sends its tag-5 payload before SyncStatus(0) and
  close. With `AnswerOnceStored`, it waits behind earlier answers and sends
  the payload exactly once when its own answer reaches the queue's head.
- `Server.OnRoomReady` runs after persistence, cluster-relay and the single
  guarded-commit peer observer are registered, before the ready barrier
  closes. Its commits, including restored complete guarded groups, are
  persisted. The peer observer uses `Doc.OnGuardedCommit`, so ordinary and
  default rooms pay no observer snapshot or update encode for it.
- Each landing and its ordinary drain reach every peer exactly once in one
  frame, including the original struct sender and the predecessor sender,
  with either `RelayIntegratedOnly` setting, and are persisted together.
  `ApplyOutcome.Integrated` remains the supplying commit alone; a guarded
  park has `Parked=true`, `Held=false` and no integrated bytes.
- Commit encoding preserves `ApplyOutcome`, `GuardedLanding.Update`,
  `Doc.OnGuardedCommit`, `LoggedUpdate.Guarded`, commit notes and ordinary
  refused-drain discard records together. Rollback restores the guarded
  queue and inserted-item lengths without adding guarded content to ordinary
  discard work. A refused landing drain follows `SetDiscardRefusedDrain`:
  with it off, ordinary content parks again; with it on, released ordinary
  structs and deletions are discarded. As for an ordinary drain, the
  discarded senders are recorded in the apply state for
  `DrainDiscardedError`; a landing has no caller to return that error to.
- A refused drain's move and subdocument restoration runs in every
  take-back, before `SetDiscardRefusedDrain` parks the queue again or
  discards what the fill released. A discarded move therefore holds no
  target, and a discarded subdocument holder leaves its subdocument
  unregistered and unattached. Speculation keeps its existing
  `keepDrainChanges` path for a drain it does not take back; its final
  rollback still restores the document. Split-budget and scan-budget
  take-backs use the same restoration.
- `ApplyReport.Structs` includes guarded structs. `StateBytes` excludes them
  before integration, then includes the landing and ordinary drain's growth,
  even when the drain is unjudged and parked content is out of state.
  Merging the drain's results preserves discard counts, senders, scan counts,
  report counts, check panics and the landing's `ApplyBudget.Integrated`
  callback. Both pending queues share the item cap; duplicate guarded
  resends consume no extra slot.

The historical sections below are unchanged from v1.55.1-legion.17.

## v1.55.1-legion.17

This release holds every member of v1.55.1-legion.9 and every member of
v1.55.1-legion.16, on the same series base, `rc/v1.55.1-sami.10`, so one
release carries both lines that grew from v1.55.1-legion.7. It is
v1.55.1-legion.16's parent set, with three changes:

- `rel/v1.55.1-apply-check` at 7d1b947f is replaced by
  `rel/v1.55.1-transaction-reads` at 3500f186, which stacks on
  `rel/v1.55.1-live-document` and so on `rel/v1.55.1-apply-check`: the reads
  of v1.55.1-sami.42 and v1.55.1-sami.43, below. `rel/v1.55.1-live-document`
  rewrites `ApplyView` in `crdt/apply_check.go`, as v1.55.1-legion.9
  published it.
- `rel/v1.55.1-xml-child-markers` at 6cdeaf6b is added: v1.55.1-sami.41,
  below.
- `rel/v1.55.1-peer-hooks` is advanced from ea23e160 to 8dc6e1d0: a join
  hook's context ends with its connection. `OnPeerJoin` ran with the request
  context, which ends only when `ServeHTTP` returns, and `ServeHTTP` waited
  for the hook, so a join hook that waited on its context held the peer. The
  join hook now gets `context.WithCancel` of the peer's context, which the
  disconnect path cancels before it waits for the hook; it keeps the request
  context's values. `OnPeerLeave` keeps the request context
  (`TestOnPeerJoinContextEndsWithTheConnection`).

v1.55.1-legion.9's other two members that v1.55.1-legion.16 does not name
are carried under a newer tip: 1bc9c59d (`rel/v1.55.1-close-handshake`) under
`rel/v1.55.1-read-after-failed-write` at a96b5751, and 0689a24f under
`rel/v1.55.1-idle-sweep-pass` at bebe72e5.

The starting tree is the three-way merge of v1.55.1-legion.16 and
v1.55.1-legion.9 over v1.55.1-legion.7, which leaves no code conflict.
It preserves both releases' integration resolutions.
The release then applies the peer-hooks advance from ea23e160 to 8dc6e1d0.
That advance has two conflicts, resolved as follows:

- `provider/websocket/peer.go` keeps both `answers peerAnswers` and
  `cancelJoin context.CancelFunc`.
- `provider/websocket/server.go` moves the teardown defer after the join-hook
  setup. The moved defer keeps the close-handshake body's `answered` and
  `lingerClose` behavior.

The inherited resolutions include v1.55.1-legion.9's composition of
`rel/v1.55.1-transaction-reads` with `rel/v1.55.1-parked-out-of-state`.
`WithEncodeStructCount` counts what the full encode writes.
`Transaction.EncodePendingAsUpdateV1` encodes parked work under
`SetParkedOutOfState` too.
`TestTransactionReadsOfParkedWorkOutOfState` covers these cases.
The release also keeps v1.55.1-legion.16's resolutions, including the
`crdt/parked_out_of_state_test.go` expectation and `crdt/text_items.go` comment.
The release logs keep v1.55.1-legion.16's sections, then v1.55.1-legion.9's
sections, then the inherited historical sections.

### Frozen member heads

The release has 21 direct parents: the series-base carrier and 20 members.

| Parent | Commit |
| --- | --- |
| Series-base carrier, `rel/v1.55.1-no-internal-names` | `79cfac3a13ed522608452fb12a4dc61b33827a1e` |
| `fix/apply-report-state-bytes` | `cc9c664214fec4a325522c1929271d1136dbd612` |
| `rel/v1.55.1-split-one-path` | `777a1618062e7d223d52e5e1f4686a53e2282804` |
| `rel/v1.55.1-client-count` | `6e17b9212fee1fa69770666261f6998d4877e81c` |
| `rel/v1.55.1-read-after-failed-write` | `a96b57514b696419df9f449f4e3b16b506603d44` |
| `rel/v1.55.1-answer-once-stored` | `fc8ef45269ce91c7e409ccae4bc072c4754f19e0` |
| `rel/v1.55.1-parked-record-peak` | `9fcfb7adba3fa56cde41122f55e0e65d46e3861c` |
| `rel/v1.55.1-held-structs-differ` | `75dd3d4e30b62b4fc8170e4cb91b81047b42135f` |
| `rel/v1.55.1-parked-out-of-state` | `1b1baf74ab3b5987829d4f00f625f583f3b37025` |
| `rel/v1.55.1-peer-update-context` | `846d32eee278559e3ea1f8eb9d291be76820dadc` |
| `rel/v1.55.1-race-budget` | `f8ad336706a32e6b22692a36e969b0b5f263927e` |
| `rel/v1.55.1-unsubscribe-slot` | `6fe942a7ce1da5dda08053166cfc4621b9fada9e` |
| `rel/v1.55.1-load-context` | `931962105edb3121b86fba6883add9749100205e` |
| `rel/v1.55.1-idle-sweep-pass` | `bebe72e519da4187d140f1b98345b99be9bfaa13` |
| `fix/persist-observer-never-waits-sami.11` | `53af15bc04fd59f22c0486e281ac68d1de72c9c5` |
| `rel/v1.55.1-gorilla-websocket-mask-key` | `bbca32c12a6a89d2ae671ce74980d8e41adb17af` |
| `rel/v1.55.1-transaction-reads` | `3500f186e74955c78da2aaa98092d7c02c9135b6` |
| `rel/v1.55.1-peer-hooks` | `8dc6e1d0afc65dc84edfd4aa29f927ff3b03a5fd` |
| `fix/xml-text-keyed-positions` | `4b193b32424c3f8d167c8e88f8188092c8be63af` |
| Ordered text-item identities | `9937f429b398cda3e85ab9b4bed61e9456736fa4` |
| `rel/v1.55.1-xml-child-markers` | `6cdeaf6b9e640d44afab81648b73772df0195a15` |

These earlier published member heads remain through descendants, not as
additional direct parents:

| Member | Earlier head | Direct parent that carries it |
| --- | --- | --- |
| `rel/v1.55.1-apply-check` | `7d1b947f42955c9ea25b6319898b5f484b0e419d` | `3500f186e749` |
| `rel/v1.55.1-live-document` | `1db5ff53607b7098e963104c8f390f5b3c9d7289` | `3500f186e749` |
| `rel/v1.55.1-peer-hooks` | `ea23e1607c8c0d8a606306f2b8c5b1b68baf9acd` | `8dc6e1d0afc6` |
| `rel/v1.55.1-close-handshake` | `1bc9c59da9cad7b21a1cc82cb86d554984e92e2b` | `a96b57514b69` |
| `rel/v1.55.1-idle-sweep-pass` | `0689a24fdb1ddf3750590e47b65c7e662e529e1d` | `bebe72e519da` |

## v1.55.1-legion.16

This release adds one read-only `crdt` method and fixes text next to an
attribute and one case of a text's observer delta. There are no wire format
or default changes.

### The items of a text, in document order

`YText.EachTextItem` calls a function with each item of a text's sequence in
document order, tombstones and formatting markers included, until the
function returns false. Each `TextItem` carries the item's `ID`, the `Origin`
and `OriginRight` it was inserted between, the UTF-16 `Index` where it
starts in the sequence, its clock length `Len`, `Deleted`, and its
`Content`. The Yjs text API produces a `*ContentString`, a `*ContentEmbed`,
a `*ContentFormat` marker, a `*ContentType` for an embedded shared type, or
the `*ContentDeleted` the garbage collector leaves for a tombstone. Other
content kinds from peer updates are reported unchanged. Live countable
content advances `Index`. Formatting markers and tombstones do not.
`YXmlText` has the method through its embedded `YText`.

A text's map attributes, such as those a Yjs peer sets with `setAttribute`
on a `Y.Text` or a `Y.XmlText`, are not part of its sequence. As in Yjs, the
walk does not visit them, and they add nothing to any `Index`.

`Content` is the document's own value, not a copy. A later change to the
document can change it in place: an insert inside a text run, for example,
splits the run and shortens its `*ContentString`. A caller copies what it
keeps past the next change.

An editor binding can map every position of a text's sequence to the ID of
the character there in one walk, where `CreateRelativePositionFromIndex`
walks the text once for each position, and can read each item's origins and
where each tombstone sits in the text, which no other public reader returns.

Unlike `ToString` and `ToDelta`, `EachTextItem` takes no lock, so it runs
inside a `Transact` callback and inside a `WithApplyReport` callback.
Anywhere else it is safe only on a document no other goroutine writes, such
as a private copy one goroutine applies updates to. The function must not
change the document or call a method that takes its lock. A walk that only
reads allocates nothing.

### Fixed: text positions next to an attribute

Yjs keeps the attributes of a `Y.XmlText` or `Y.Text` (set with
`setAttribute`, the empty key included) out of the text. ygo holds them in the
same list as the text and counted them as characters: Yjs's XML text `ab`
with `lang=en` had length 3 here, `Insert(1, "X")` gave `Xab`, and a Yjs peer
read the inserted character as the new value of `lang`. `Len`, inserts,
deletes, formatting, `ApplyDelta`, observer deltas, relative positions, the
rollback of a refused update, undo and redo, and the format cleanup now step
over attributes as Yjs does, so the same insert gives `aXb` on both sides and
`lang` stays `en`.

### Fixed: an observer delta keeps a format change next to an unchanged marker

A retain in an observer delta that ran across a pre-existing format marker
closing a change lost the attributes of that change. The retain now ends at
the marker, as in Yjs.

## v1.55.1-legion.15

This release holds the members of v1.55.1-legion.14, on the same series base,
`rc/v1.55.1-sami.10` at 1398b7a7, with one member advanced:

- `rel/v1.55.1-idle-sweep-pass` at bebe72e5 (was 4e8716d8): comments and
  release notes only. The comments that give the idle sweeper's start
  condition now name `ManualIdleSweep`, the field's doc says what false does,
  a test comment that credited the wrong check is gone, and the
  v1.55.1-sami.40 entries name the method and the field, each with its own
  verb.

No code changes.

## v1.55.1-legion.14

This release holds the members of v1.55.1-legion.13, on the same series base,
`rc/v1.55.1-sami.10` at 1398b7a7, with one member advanced:

- `rel/v1.55.1-read-after-failed-write` at a96b5751 (was 1bc9c59d, the tip of
  `rel/v1.55.1-close-handshake`, which it stands on and still carries):
  v1.55.1-sami.44 (the block below). A failed write to a peer no longer closes
  the connection. The server stops writing to that peer, reads on, and applies
  what the peer sent until the peer's close frame, the end of the stream, or
  five seconds after the failure. Its new tests are
  `TestInteg_WriterExit_ALeavingPeersLastUpdateIsAppliedAfterAFailedWrite`,
  `TestInteg_WriterExit_AConnectedPeerWhoseWriteFailedLeavesItsRoom`,
  `TestUnit_Peer_WriteToConn_FailedWriteKeepsReading` and
  `TestUnit_Peer_SetReadLoopDeadline_KeepsAFailedWritesDeadline`; they replace
  `TestUnit_Peer_WriteToConn_FailedWriteDropsInput`.

The release commit resolves no code conflict, and no other code changes.

## v1.55.1-sami.44

This release fixes an update lost from a peer that leaves while the server
writes to it. There are no API or wire format changes.

### An edit sent just before a page closes

A browser that closes a page, or navigates away from it, sends its last frames
and a WebSocket close frame (1001, going away), then drops its connection
without waiting for the server's close. When the room wrote to that browser
before the server had read those frames, for example to pass on another peer's
edit, the write failed with a broken pipe. The server then closed the
connection and dropped every frame it had not yet read, so the page's last
edit, already in the server's receive buffer, never reached the room.

The server now stops writing to a peer whose write failed: it drops the frames
queued for the peer and queues no more, but leaves the connection open. It goes
on reading what the peer sent and applies it as before, and ends the
connection on the peer's close frame, at the end of the stream, or five seconds
after the failure, whichever comes first; the peer then leaves its room. The
five seconds are the closing handshake's wait (v1.55.1-sami.15), and they hold
however much the peer goes on sending, so a peer that stays connected after a
write to it passed `PeerWriteTimeout` leaves its room up to five seconds later
than before. A write that fails once the server has closed the connection, or
begun to close it, ends it as before. The warning a failed write logs still
begins with `write to peer failed`, and now reads `write to peer failed; stop
writing, read on until the close`.

## v1.55.1-legion.13

This release holds the members of v1.55.1-legion.12, on the same series base,
`rc/v1.55.1-sami.10` at 1398b7a7, with one member advanced:

- `rel/v1.55.1-idle-sweep-pass` at 4e8716d8 (was 5508fd63): `Server` gains
  `ManualIdleSweep`. While it is true, the server starts no background idle
  sweeper, so no ticker sweep runs and only `SweepIdleRooms` sweeps, the
  evictions of the `MaxResidentRooms` bound included. False, the default,
  starts the sweeper as before. The member's tests are now
  `TestUnit_SweepIdleRooms_SweepsAtTheInstantItIsGiven`, which sets the field
  in place of an unexported switch, and
  `TestUnit_ManualIdleSweep_OnlyTheSweepEvictsOverTheCap`.

No other code changes.

## v1.55.1-legion.12

This release holds the members of v1.55.1-legion.11, on the same series base,
`rc/v1.55.1-sami.10` at 1398b7a7, with one member advanced:

- `rel/v1.55.1-idle-sweep-pass` at 5508fd63 (was 0689a24f): a test change
  only. `TestIdleSweep_SweepIdleRoomsSweepsAtTheInstantItIsGiven` now keeps
  the background idle sweeper from starting before it makes its first room, so
  no ticker exists while it runs and the test alone chooses when a sweep runs.
  `Server.SweepIdleRooms` and the sweeper are unchanged.

No code outside that test changes.

## v1.55.1-legion.11

This release holds the members of v1.55.1-legion.10, on the same series base,
`rc/v1.55.1-sami.10` at 1398b7a7, with one member advanced:

- `rel/v1.55.1-peer-hooks` at ea23e160 (was bb11b43c): a join hook may close
  its own room. `OnPeerJoin` ran on the connection goroutine before the read
  loop, so a join hook that called `CloseRoom(name, true)` waited forever:
  `CloseRoom` waits for each peer's read loop, and this peer's read loop could
  start only after the hook returned. `OnPeerJoin` now runs on a goroutine of
  its own, started at the same point (after the peer is in the room, after the
  locks that add it are released and after `OnFirstPeer`). `handleDisconnect`
  waits for it before it removes the peer, so the peer stays in the room until
  its join hook returns, `OnPeerLeave` still runs right after the removal and
  never before the join hook returned, and `ServeHTTP` returns only after the
  hook. `CloseRoom` keeps its wait for each peer's read loop
  (`TestOnPeerJoinMayCloseItsRoom`).

The release commit resolves one conflict, in `provider/websocket/peer.go`: the
file is v1.55.1-legion.10's, with the member's `joinDone` field and its wait in
`handleDisconnect` before the peer is removed. No other code changes.

## v1.55.1-legion.10

This release holds the members of v1.55.1-legion.7, unchanged, on the same
series base, `rc/v1.55.1-sami.10` at 1398b7a7, and one more member:

- `rel/v1.55.1-peer-hooks` at bb11b43c: `provider/websocket` `Server.OnPeerJoin`
  and `Server.OnPeerLeave`, two optional per-peer hooks. `OnPeerJoin` runs once
  a peer is in the room's peer set, after the locks that add it are released
  (after `OnFirstPeer` when that peer made the room's first). `OnPeerLeave` runs
  in `handleDisconnect` right after the peer is removed and those locks are
  released, before the last-peer persistence flush and `OnLastPeer`, also when
  shutdown or a room eviction disconnects the peer. Each runs once for a peer
  that joined, with the peer's request context, through `safeHook`, and never
  for a request that registers no peer. Both are nil by default, so a server
  that sets neither behaves as before
  (`TestOnPeerJoinRunsOnceThePeerIsInTheRoom`,
  `TestOnPeerLeaveRunsOnceThePeerIsRemoved`).

It does not hold the members that v1.55.1-legion.8 and v1.55.1-legion.9 added
(`rel/v1.55.1-live-document`, `rel/v1.55.1-transaction-reads` and
`rel/v1.55.1-xml-child-markers`): its consumer pins v1.55.1-legion.7, and a
release that held them would bring their changes to that consumer with this
one. `rel/v1.55.1-apply-check` is a member at 7d1b947f, as in
v1.55.1-legion.7.

The release commit resolves one conflict, in `provider/websocket/peer.go`:
the file is v1.55.1-legion.7's, with the member's `OnPeerLeave` call right
after the unlocks that follow `delete(rm.peers, p)` in `handleDisconnect`,
before `ForgetParkedOrigin`, the semaphore release and the flush. No other
code changes.

## v1.55.1-legion.9

This release holds the members of v1.55.1-legion.8 on the same series base,
`rc/v1.55.1-sami.10` at 1398b7a7, with `rel/v1.55.1-live-document` advanced
to a member stacked on it:

- `rel/v1.55.1-transaction-reads`, on `rel/v1.55.1-live-document`: reads of a
  map, the state vector, the parked work and an element's attributes inside a
  transaction, a walk of a text's content kinds, `WithEncodeStructCount` for
  `Doc.Speculate`, and `ApplyUpdateV1With` with `WithoutFormatCleanup` and
  `WithoutPendingRetry` (the v1.55.1-sami.43 block below).

The release commit resolves the release logs. It also makes two changes so
that the new member composes with `rel/v1.55.1-parked-out-of-state`, whose
full encode cuts each parked struct at its client's clock in the document,
and merges no parked content into a document's state under
`SetParkedOutOfState`. No other code changes:

- `WithEncodeStructCount` counts what that encode writes: a parked struct is
  cut at its client's clock in the document, or left out where it lies below
  that clock, and a document whose parked content is out of its state counts
  the structs of its store only.
- `Transaction.EncodePendingAsUpdateV1` encodes the parked work under
  `SetParkedOutOfState` too, since it encodes what is parked and not the
  document's state. It returns nil where every parked struct lies below its
  client's clock in the document and no delete range is parked.

This release commit adds `TestTransactionReadsOfParkedWorkOutOfState`, which
holds both.

## v1.55.1-sami.43

This release adds reads that run inside a transaction, a struct count for
`Doc.Speculate`, and two options for one apply of an update. There are no
wire format changes, and a document that does not use them behaves as before.

### Read the document inside a transaction

`YMap.Get`, `YMap.Entries`, `Doc.StateVector` and `Doc.PendingStats` take the
document's lock, so inside a `Transact` or `Doc.Speculate` callback they
deadlock. The transaction now gives the same answers without a lock:
`Transaction.MapGet`, `Transaction.MapEntries`, `Transaction.StateVector`,
and `Transaction.PendingDeleteRanges`, the number of parked delete ranges.
`Transaction.EncodePendingAsUpdateV1` encodes the parked structs and delete
ranges as one update, as the full encode merges them, and returns nil when
nothing is parked. `Transaction.EachXMLAttribute` calls a function with each
attribute `GetAttributeValues` returns, the preliminary attributes of a
detached element included, and builds no map. Each read panics once the
transaction has committed.

`YText.EachContentKind` calls a function with the content kind of each live
item of a text, the value's kind for an embed, in document order. It takes no
lock and allocates nothing, so it runs inside a transaction and inside a
`Doc.View` callback.

### Count the structs of a full encode

`WithEncodeStructCount` makes `Doc.Speculate` report, after its function's
transaction has finished and before the document is restored, how many
structs `EncodeStateAsUpdateV1` would write: the store's structs, the parked
ones, and a skip struct before each parked struct past a gap. An apply of
that update compares the same count with its cap of 1<<20 structs. The count
is made without encoding.

### Apply an update without its cleanup or its retry

`ApplyUpdateV1With` takes options for one apply, and `Doc.Speculate` applies
the same options to each of its prior updates. `WithoutFormatCleanup` runs no
format cleanup after the apply. `WithoutPendingRetry` does not retry what the
document held parked before the apply, neither its pending structs nor its
pending delete ranges, so they stay parked until a later apply retries them.
With neither option, an apply and `Doc.Speculate` behave as before.

Tests: `TestSpeculateReadsTheMapInsideItsFunction`,
`TestSpeculateReadsTheStateVectorInsideItsFunction`,
`TestElementAttributeWalkAnswersAsGetAttributeValues`,
`TestSpeculateReportsTheStructCountItsEncodeWouldWrite`,
`TestTextItemWalkReportsEachContentKind`,
`TestSpeculateReadsThePendingWorkInsideItsFunction`,
`TestSpeculateAppliesPriorsWithoutFormatCleanup`,
`TestSpeculateLeavesAnExistingQueueParkedUnderTheOption`, and
`TestApplyUpdateLeavesTheExistingQueueParkedUnderTheOption`.

## v1.55.1-legion.8

This release holds the members of v1.55.1-legion.7, unchanged, on the same
series base, `rc/v1.55.1-sami.10` at 1398b7a7, and two more members:

- `rel/v1.55.1-xml-child-markers`: an XML fragment's or element's index calls
  (`Insert`, `Delete` and the inserts of new children) start from the type's
  search markers, as `YArray`'s do, and an attribute write keeps them, so
  replacing every other child costs work in proportion to the children, and
  `EachChild` visits the children with no slice (the v1.55.1-sami.41 block
  below).
- `rel/v1.55.1-live-document`, on `rel/v1.55.1-apply-check`: `Doc.View` reads
  the document under its read lock, `WithCommitNote` and `SetCommitNote` note
  each commit that changed the document under its write lock, on
  `LoggedUpdate.Note`, and `Doc.Speculate` runs a local transaction after a
  list of prior updates and rolls the document back once its update is
  encoded (the v1.55.1-sami.42 block below).

The release commit resolves, by hand, the conflicts between
`rel/v1.55.1-live-document` and the parked-content and apply-report members
of this line (`fix/apply-report-state-bytes`, `rel/v1.55.1-parked-record-peak`,
`rel/v1.55.1-parked-out-of-state`, `rel/v1.55.1-answer-once-stored`) in
`crdt/apply_rollback.go`, `delete_set.go`, `doc.go`, `item.go`,
`pending_resolver.go` and `transaction.go`. Every member keeps its behaviour,
and no other code changes:

- A remote apply keeps its encoded-state tally, its apply report and its
  parked-origin records, and a `Doc.Speculate` of the same updates keeps the
  budget and the apply check but writes no report and schedules no callback.
  Its rollback restores the pending queue's bytes, tail, delete counts and
  peak, and the parked-origin records, as well as what the member journals.
- A commit that parks deletes or extends a held span records its fresh ranges
  once, before the merge into the pending delete set, for both the commit
  note and the parked-origin records, and a commit gives
  `ApplyOutcome.Integrated` and its commit note together.
- Under `Doc.Speculate`, a prior whose drain is taken back on a document that
  discards refused drains (`SetDiscardRefusedDrain`) is seen by fn without
  the content the drain released, and the final rollback restores that
  content and the pending delete ranges; the discard writes no apply report
  and no parked-origin record. This release commit adds
  `TestSpeculateRestoresContentFromADiscardedDrain`, which holds it.

## v1.55.1-sami.42

This release adds three opt-in document APIs. There are no wire format
changes, and a document that does not use them behaves as before.

### Read one version of the live document

`Doc.View` holds the read lock for the callback. Use its `ApplyView` to read
text, maps, arrays, and XML without taking another lock. The view can also
clone the document, encode its full V1 state, or return its state vector
while a writer waits. Read the view only on the callback's goroutine. A read
after the callback returns panics on any goroutine. A read already running on
another goroutine when the callback returns is not protected.

### Attach a note to a commit

`crdt.WithCommitNote` and `Doc.SetCommitNote` install a callback that reads the
committed state under the write lock, before any observer runs. It runs once
per changed transaction. A remote apply can park data, drain parked data, or
do both within one transaction. Format cleanup, if it changes the document,
is a separate commit. A refusal or a no-op produces no note. Every open
update log stores the callback's result as `LoggedUpdate.Note`.

### Encode a transaction without committing it

`Doc.Speculate` temporarily applies the given prior V1 updates in order under
the write lock. It then runs a local transaction using the given client ID
and encodes only that transaction's V1 update. It uses a journal, not a copy
of the document. If a bounded apply accepts a prior update but rolls back its
drain of parked data, the local transaction sees the accepted update without
the drain's changes. The journal restores the original state and pending
queue. An error returns no update. A panic continues after restoration.
Speculation never changes the document's client ID, calls an observer, logs
an update, makes a commit note, or runs garbage collection.

Apply bounds judge the prior updates without garbage collection between
them. A prior can exceed a bound here even if `ApplyUpdate` would accept it
after collecting. `Speculate` returns the bound's error and restores the
original state.

Tests: `TestViewReadsBesideTransactions`, `TestViewRefusesAReadAfterItReturns`,
`TestViewCopiesWhileAWriterWaits`, `TestCommitNoteSeesEveryCommit`,
`TestSpeculateLeavesTheDocumentByteIdentical`, and
`TestSpeculateWritesWhatACloneWrites`.

## v1.55.1-sami.41

This fork release retains the complete
[v1.55.1-sami.11 release](https://github.com/sjawhar/ygo/releases/tag/v1.55.1-sami.11).
There are no wire format changes, and existing APIs behave as before.

### Search markers for XML child edits

Indexed insertion and deletion in `YXmlFragment` and `YXmlElement` start from
a nearby search marker when one is available. This avoids scanning the child
list from the start for each replacement. Attributes do not count toward
child positions. Local and remote attribute writes preserve cached child
positions.

### Iteration without a child slice

`EachChild` on `YXmlFragment` and `YXmlElement` visits live children in
`Children()` order without allocating a slice. The callback returns false to
stop early.

`TestXmlChildMarkersMatchTheColdWalk` compares children and update bytes,
`TestXmlChildIterationAllocatesNoSlice` checks order and allocations, and
`TestScatteredXmlReplacementsAreLinear` counts items examined during edits.
`TestXmlAttributeUpdatesKeepChildMarkers` checks the same work bound with
local and remote attribute writes interleaved.

## v1.55.1-legion.7

This release holds the members of v1.55.1-legion.6, unchanged, on the same
series base, `rc/v1.55.1-sami.10` at 1398b7a7, and two more members:

- `fix/persist-observer-never-waits-sami.11` at 53af15bc: v1.55.1-sami.14
  (8f10e78e) and one test commit. It carries the two `provider/websocket`
  persistence fixes of v1.55.1-sami.12, "the persistence observer never waits
  on a running worker" and "a wait on the overflow queue covers only what was
  queued before it", and the corrections of their comments in
  v1.55.1-sami.13 and v1.55.1-sami.14 (the blocks below). The test commit
  changes only `persistence_never_waits_test.go`: its imports are grouped and
  its marks slice is preallocated, as the lint requires.
- `rel/v1.55.1-gorilla-websocket-mask-key` at bbca32c1: the root module and
  `mobile/` require `github.com/gorilla/websocket`
  v1.5.4-0.20240701034025-d67f41855da4 in place of v1.5.3, which fixes
  GO-2026-6278 (GHSA-w67g-5rqw-f597), a weak random source for the WebSocket
  mask key, which `govulncheck` traces through `Server.ServeHTTP` and the
  client's dial. It is the advisory's own fixed version, and not a later one:
  from gorilla's next commit, 8915bad, `Upgrader.Upgrade` reads the socket
  through net/http's request reader, whose read error cancels the request
  context, and the context watcher then closes a connection the closing
  handshake still drains, so a peer still reading when the wait ends gets a
  reset and no close code
  (`TestInteg_CloseHandshake_APeerStillReadingWhenTheWaitEndsReceivesTheCloseCode`).

The release commit resolves two conflicts between
`fix/persist-observer-never-waits-sami.11` and the
`provider/websocket` features of this line. Both sides keep their behaviour,
and no other code changes:

- `applySyncUpdate`, in `peer.go`: before it applies a read-write peer's
  update, the read loop now waits on the room's persistence queue
  (`awaitPersistence`), as on the member. Under `Server.AnswerOnceStored` it
  takes the update's place among the peer's answers before that wait, as in
  v1.55.1-legion.6, so a close (`Server.ClosePeer`) or a SyncStep1
  (`Server.ResyncPeer`) asked for while it waits still goes out after the
  answer to that update. The relay under `Server.RelayIntegratedOnly` and the
  answer under `Server.AnswerParkedNotApplied` are unchanged.
- The room's persistence observer, in `server.go`: it still first counts the
  commit as a store the answers wait for (`armStore`), as in
  v1.55.1-legion.6, and then hands the update to the worker through the
  member's `persistUpdate`, which never waits on a running worker. The
  comment that described the old blocking send is removed, as on the member.

## v1.55.1-sami.40

This fork release retains the complete
[v1.55.1-sami.11 release](https://github.com/sjawhar/ygo/releases/tag/v1.55.1-sami.11)
and adds one method and one field to `provider/websocket`. There are no wire
format changes, and a server that neither calls the method nor sets the field
behaves exactly as before.

### Run an idle-room sweep at a chosen instant

`Server.SweepIdleRooms(now)` runs one pass of the idle-room sweeper. It applies
the same timeout and room limit as the background pass, with the same flush
before eviction and `OnUnloadDocument` callback after eviction.

The background sweeper runs on a ticker and reads the wall clock, so a test
cannot choose when it runs or what time it uses. A test can keep production's
`RoomIdleTimeout` and call `Server.SweepIdleRooms(now)` with an instant past
the room's idle deadline, without waiting for the timeout or the next tick.

With `Server.ManualIdleSweep` set, the server starts no background sweeper, so
every sweep a test sees is one it ran with `SweepIdleRooms`, including the
evictions the `MaxResidentRooms` bound asks for. Set it before the first room.

## v1.55.1-sami.14

This fork release retains the complete
[v1.55.1-sami.13 release](https://github.com/sjawhar/ygo/releases/tag/v1.55.1-sami.13)
and corrects more comments of its `provider/websocket` persistence fix. There
are no code, behaviour, API or wire format changes: the code is the code of
v1.55.1-sami.12 and v1.55.1-sami.13. The same correction is released on the
v1.55.1-sami.2 line as
[v1.55.1-sami.2.4](https://github.com/sjawhar/ygo/releases/tag/v1.55.1-sami.2.4).

### What the comments, and the earlier notes, said wrongly

Some comments of the fix, and the notes of v1.55.1-sami.12 and
v1.55.1-sami.13, said more than the code does. A reader who trusts them could
rely on a guarantee the code does not give, so the comments now say what the
code does.

A teardown flush (the last peer leaving, idle eviction, `CloseRoom`) first waits
for the updates queued for the room's feeder when it began to reach the
worker's channel, and it returns early, with no flush, once the worker has
exited. It then asks the worker to flush and waits for its answer; the worker
takes what its channel holds after it has the request, which can include
updates handed over after the flush began. It does not guarantee every update
committed before it: a transaction's observers run after it has released the
document's lock, so an update whose observer had not run when the flush began
can be left out.
The v1.55.1-sami.12 notes said teardown's flush "covers every update committed
before it".

Once the worker has retired, an update the feeder has sent is stored by the
worker's final drain when it reaches the channel in time, and otherwise by
whichever `persistStranded` call takes it from the channel, the feeder's or a
committer's; the feeder writes what it has not sent through `persistStranded`
itself. The v1.55.1-sami.12 notes said the feeder "stores what it still holds
itself".

The store does not always end up with every update. A store that fails for a
retired worker is logged and dropped, a store the worker's final drain makes
is not retried when it fails, and a `Shutdown` whose `ctx` runs out can return
with what a feeder still holds not stored. The v1.55.1-sami.12 notes said
"each is stored once and none is lost".

On the per-update path (`PersistCoalesceWindow = -1`) the worker keeps a failed
store for its exit only when its context is cancelled as it checks after the
store returned, whatever the adapter's reason, and drops the other failures. A
feeder can start after its worker has exited. The observer's bookkeeping costs,
on each call, an atomic add as it enters and one as it leaves, and, when a
leave brings the count of writers to zero, a mutex, a channel allocation and a
close; a comment said "two atomic adds".

## v1.55.1-sami.13

This fork release retains the complete
[v1.55.1-sami.12 release](https://github.com/sjawhar/ygo/releases/tag/v1.55.1-sami.12)
and corrects comments of its `provider/websocket` persistence fix. There are
no code, behaviour, API or wire format changes: the code is the code of
v1.55.1-sami.12. The same correction is released on the v1.55.1-sami.2 line as
[v1.55.1-sami.2.3](https://github.com/sjawhar/ygo/releases/tag/v1.55.1-sami.2.3).

### What the comments, and the v1.55.1-sami.12 notes, said wrongly

Some comments of the fix, and the notes of v1.55.1-sami.12, said more than the
code does. A reader who trusts them could bring back the deadlock the fix
removes, so the comments now say what the code does.

A peer does not add at most one update to the overflow queue at a time. Its
read loop waits before each message it applies, so until the worker retires a
peer has in the queue at most the commits of the one message it is applying.
That can be more than one update: the document's format cleanup
(`crdt.WithFormatCleanup`) commits a local transaction in the same apply, and
consumer code the apply runs can commit too. Once the worker has retired, the
read loop no longer waits.

A commit never waits on a running worker, but a retiring one can hold it.
With no feeder running, a commit made while the worker retires waits for the
worker's final drain, which calls the adapter. An adapter that waits on
something the committer holds, such as a lock of yours, then deadlocks it, as
since #229. A comment said this wait cannot deadlock; that is corrected.

The queue keeps the order the persistence observer ran in, which need not be
commit order: observers fire after the document's lock is released, so the
commits of two goroutines can reach it in either order, and a commit that an
earlier observer makes reaches it before the commit that triggered it. A flush
covers the updates handed over before it began.

The unbounded queue can cost more than its depth and the time to store it.
`Shutdown` waits for a feeder only until its `ctx` runs out, and then returns
`ctx.Err()` with the rest of the queue not stored; and what a feeder still
holds when teardown returns can be stored after a room of the same name has
loaded again and written. The v1.55.1-sami.12 notes say "not lost or
reordered updates" and "none is lost"; that holds only for a `Shutdown` whose
`ctx` lasts until every feeder has stored its queue.

## v1.55.1-sami.12

This fork release retains the complete
[v1.55.1-sami.11 release](https://github.com/sjawhar/ygo/releases/tag/v1.55.1-sami.11)
and fixes a deadlock between a room's committers and its persistence worker
in `provider/websocket`. There are no API or wire format changes. The same
fix is released on the v1.55.1-sami.2 line as
[v1.55.1-sami.2.2](https://github.com/sjawhar/ygo/releases/tag/v1.55.1-sami.2.2).

### A commit no longer waits on a running persistence worker

A room's `doc.OnUpdate` observer handed each committed update to the
persistence worker's 256-slot channel with a blocking send. Once the worker
fell 256 updates behind, that send blocked the committing goroutine inside
its commit, which the channel's own comment says must not happen (N-H7: a
slow storage backend must not block the `Transact` caller). A committer that
held what the adapter waits on, such as a lock of the consumer's or a write
the adapter must see finished, then deadlocked the room: the worker waited on
the committer and the committer on the worker. Upstream reearth/ygo main
4b157ac has the same send.

An update that cannot go into the channel at once now queues on a per-room
queue, and a feeder goroutine hands that queue to the worker. The worker
still receives the room's updates in commit order, and each is stored once
and none is lost: while the feeder runs, every new update queues behind it,
and once the worker retires the feeder stores what it still holds itself, as
a committer has done since #229.

### Where storage lag is felt now

A peer is slowed at its read loop instead of inside its commit. Before a
peer's next update is applied, its read loop waits until the updates queued
beyond the buffer when it began to wait have been handed to the worker;
updates committed after that do not extend the wait, and a peer adds at most
one update to the queue at a time. A parked peer used to resume when one slot
of the channel freed. It now resumes when the backlog queued before it has
been handed on, so one slow store holds every peer in the room until that
backlog is through.

Teardown's flush, when the last peer leaves, on idle eviction and in
`CloseRoom`, covers every update committed before it and waits for no later
one: it waits for the updates queued before it began, and the worker then
stores what its channel held when the flush reached it rather than storing
until the channel is empty. A writer that keeps committing no longer holds
teardown open. Updates committed after the flush began that the feeder still
holds are stored once the worker has gone, possibly after teardown returned
and after a reload of the same room name bootstrapped from the store. The
store ends up with all of them, and a CRDT log converges whatever order its
updates land in, but a room reloaded meanwhile holds them only once its name
is loaded again.

One wait remains on a commit: a commit made while the room's worker is
retiring, with no feeder running, waits for the worker's final drain and then
stores its update itself, as since #229. That is a wait on a worker that has
stopped taking updates, not on a running one.

### The trade: unstored updates have no bound

Committed updates that are not yet stored now have no bound. Peers are
throttled at their read loop, so untrusted input cannot size the queue, but
`Server.Apply`, `Server.Inject` (the relay's inbound path) and consumer code
holding the `*crdt.Doc` are not throttled: a writer that outpaces the adapter
grows the queue for as long as it writes. The cost is the queue's depth and
the time it takes to store that queue, which `Shutdown` waits for, not lost
or reordered updates. In a measurement of this change's first version
(476670a2, on the v1.55.1-sami.2 line), with a 2 ms adapter, coalescing off
and one `Apply` writer, 15 seconds of commits left 25,975 updates queued,
against 256 on v1.55.1-sami.2.1, and storing them after the writer stopped
took 76.3 seconds, against 0.7 seconds; the heap stayed flat (7.2 MiB against
7.7 MiB). If you write through `Apply` or a retained document faster than
your adapter stores, pace those writers yourself.

## v1.55.1-legion.5

This release holds the same members as v1.55.1-legion.4, on the series base as
it is now: `rc/v1.55.1-sami.10` at 1398b7a7. That base commit is
sjawhar/ygo#3, `Server.CloseFrameTimeout` (the v1.55.1-sami.11 block below).
It came from other work on this fork, not from a member of this release. A
server that does not set the field behaves as before.

Two other changes:

- The close frame that the closing handshake sends for a cancel cause
  (`closeForCause`) now has the deadline that `Server.CloseFrameTimeout` sets,
  because the base made that deadline a server field. Unset, it is 1 s, as
  before.
- `TestInteg_AnswerOnceStored_TheRelayGoesOutBeforeTheStore` reads the other
  peer's frames until the relay arrives. This test change was already on its
  member branch, after the v1.55.1-legion.4 cut. The server is unchanged.

## v1.55.1-sami.11

This fork release retains the complete
[v1.55.1-sami.10 release](https://github.com/sjawhar/ygo/releases/tag/v1.55.1-sami.10)
and adds one opt-in `provider/websocket` server option. There are no wire
format changes, and a server that does not set it behaves exactly as before.

### A configurable close-frame deadline

`Server.CloseFrameTimeout` sets the deadline on the close frame `ServeHTTP`
sends when the request context is cancelled with a cause that names a close
code, as `PeerWriteTimeout` sets the deadline on every other write. Left unset
it keeps the existing 1-second default, so no deployment's behaviour changes.
The frame waits behind any write already in progress to the peer; a frame that
has not gone by the deadline is abandoned, and the peer sees the connection
close as 1006 rather than the code. An embedder that revokes sessions of peers
that may still be taking a large frame on a slow link can set a longer
deadline so the code reaches them. The connection stays open, with the peer's
input dropped, while the frame waits.

## v1.55.1-sami.39

This release fixes the memory the pending queue and the pending deletes keep
once they shrink. There are no API or wire format changes.

### Parked content keeps no room for its peak

sami.38 replaced the record of who parked each struct with a map made at its
size once it holds under a quarter of the most it has held. The same rule now
holds for every list and map of the parked content and of the pending delete
ranges that is cut, compacted or emptied in place. A Go slice cut in place
keeps its array, and a Go map keeps the slots of the most entries it has
held, so each of these kept the room of its peak, which no figure of the
document counts, for as long as anything stayed parked. A list is now copied
into one made at its length once it holds under a quarter of its array, and
a map is replaced by one made at its size once it is empty or holds under a
quarter of the most entries it has held. Each check is one comparison, and
each copy follows more than three removals for each entry it copies.

Each container of the parked content and the pending deletes was read for
this. These changed, with what each kept before the fix:

- The range list of each sender in the record of who parked each delete
  range, which a frame that bridges that sender's parked ranges compacts in
  place: 147,440 bytes once 4,096 ranges merged into one.
- The range list of each client in the pending deletes, compacted the same
  way: 90,096 bytes in the same case.
- The map of the clients that have pending deletes, from which a client is
  deleted as its ranges apply: about 82 KB once 1,024 clients' ranges
  applied. The most clients it has held is now kept beside it, and goes with
  the map wherever another map takes its place: a rollback of an apply, a
  drain of the queue taken back or discarded, and a clone.
- The set of clients given a struct since the last retry of the pending
  deletes, which each retry cleared and now drops: about 37 KB once 1,024
  clients were given one.
- The list of the pending queue's structs, which a merge that drops structs
  compacts in place: 49,120 bytes once 4,096 structs were cut to a few.
- The queue's cover, which holds each client's parked clocks as a list of
  spans that a struct bridging them merges into one in place. Past 256 spans
  the list is a tree whose cut nodes waited on a free list: about 131 KB once
  4,096 spans merged into one. The tree is now built again at its length
  once it holds under a quarter of its nodes, and the short list follows the
  list rule.

These were read and left as they are:

- The record of who parked each struct, and the list of the record of who
  parked each delete range: sami.38 holds them to this rule.
- The queue's index of structs by client and its ordered list of clients:
  both are dropped each time the queue's list is compacted, which happens
  once its emptied slots are as many as the structs it holds, so what they
  keep for removed entries stays under one slot for each struct held. The
  lists inside them follow the cover's rule.
- The clocks the queue waits for: a merge adds to them and nothing cuts them
  in place; a drain builds them again.
- The deferred moves: each client's heap is already copied once it holds a
  quarter of its capacity, and their map rebuilt once it holds half the
  clients it has held.
- A transaction's record of what it parked, and the buffers of one apply,
  merge or split: dropped at the commit or when the call returns.

## v1.55.1-sami.38

This release fixes the memory one record of a document keeps. There are no
API or wire format changes.

### The record of who parked each struct shrinks with the queue

A document that discards refused drains (`SetDiscardRefusedDrain`) keeps the
origin of the apply that parked each struct, so a discard can name its
senders. Since sami.35 a struct leaves that record by a delete as it leaves
the pending queue, and `ForgetParkedOrigin` deletes the structs of an origin
it forgets. A Go map keeps the slots of the most entries it has held, so a
document whose queue reached its cap of structs and was cut to one, by a
merge that dropped the rest, kept slots for the cap for as long as that one
struct stayed parked: about 218 KB at a cap of 4,096, which no figure of the
queue counts.

The record is now dropped once it is empty, and replaced by a map made at
its size, filled by a copy, once it holds under a quarter of the most it has
held since it was made. Each rebuild follows more than three deletes for each
entry it copies. The record of who parked each delete range, one set for each
sender, which `ForgetParkedOrigin` and its prune cut in place, is replaced by
a copy at its length under the same rule.

## v1.55.1-sami.37

This release adds one optional interface to `provider/websocket`. There are no
wire format changes, and an adapter that does not implement it is loaded
exactly as before.

### The room load's context

An adapter that implements `PersistenceAdapterLoadContext` loads a room with
`LoadDocContext(ctx, room)` instead of `LoadDoc`. `ctx` is the context of the
call that created the room: the request context of a peer's connection
(`ServeHTTP`), or the `ctx` given to `Server.Apply` or `Server.Inject`. Before
this release a load had no context, so an adapter could not bound a wait in it
by the caller's deadline, or read a value the caller put on its context. One
load serves every caller that waits for the room: an error the adapter
returns, a cancellation included, fails the load for all of them, and the next
call for the room loads it again.

## v1.55.1-sami.36

This release adds one optional callback to the apply budget. There are no
wire format changes, and a budget that does not set it behaves as before.

### A callback between an apply's integrate and its commit's observers

A remote apply integrates its update, runs the apply check, commits, and
only then runs the commit's observers. An owner that holds something for
the apply - memory it reserved for the decode, a slot of a shared pool -
could give it back only once the apply returned, after every observer. An
observer can block for long: one that hands each update to a store through
a bounded queue waits while that queue is full. The owner held the apply's
resources for that whole wait, although by then the apply's decode is
garbage and the structs it integrated are the document's.

`ApplyBudget.Integrated`, when set, is called once for the apply the budget
was returned for, after the update has integrated and the apply check has
passed it, and before the first observer: on the applying goroutine, with
the document lock released. It is called for every apply that commits,
whether or not it changed the document, and for one whose drain of the
pending queue was taken back, since its update stands. It is not called for
an apply that is refused or rolled back; its caller then gives back what it
holds when the apply returns. A panic in it is raised once the observers
have run. Nil, the default, calls nothing and allocates nothing.

When updates are stored, what is stored, and the observers' order are
unchanged.

## v1.55.1-sami.35

This release fixes two ways a room held parked content its figures did not
show, and one frame the server answered outside `Server.OnStateAnswer`'s
bound and relayed to every peer. There are no API or wire format changes.

### The record of who parked each struct holds only what the queue holds

A document that discards refused drains (`SetDiscardRefusedDrain`) records
the origin of the apply that parked each struct. A struct that left the
queue stayed in the record, which was pruned only once it named more than
twice the structs the queue held, plus 16. A peer could keep it below that:
each pass parks a string of about 900 KiB behind a gap and then a small
deleted struct that covers it, so the merge drops the string, and the queue
gains one struct where the record gains two. Every dropped string stayed
reachable from the record, up to 4,096 of them in a room, while the room's
figures counted none. A struct now leaves the record when it leaves the
queue: when a merge drops it, a drain lands it or a refused drain discards
it.

### A parked string cut at its front holds only what it keeps

When a merge cuts a parked string to the part it still holds, the part kept
was a substring of the original and kept the whole original reachable, while
`PendingStats.ContentBytes` counted only the part. The part kept now has
bytes of its own. No other content keeps more than its part when cut:
`ContentAny` and `ContentJSON` copy the values they keep, `ContentDeleted`
holds no bytes, and every other content is one clock long and is kept or
dropped whole.

### A SyncReply that carries a SyncStep1 is dropped

Hocuspocus's own server sends its sync step 1 in a SyncReply (tag 4), and
answers one it receives with a SyncStep2 to the sender alone, relaying
nothing. The WebSocket server, given one by a writable peer, built that
SyncStep2 outside `Server.OnStateAnswer`'s bound and threw it away, and
relayed the step 1 to every other peer, each of which answered with a
SyncStep2 against the state vector it carried; the sender got nothing. Such
a frame is now dropped, which keeps the bound, and logged at debug level; a
read-only peer's was already dropped. A SyncReply carrying a SyncStep2 or an
Update is applied and relayed as before.

## v1.55.1-sami.34

This release clears the slot each removal from a long-lived list vacates.
There are no API or wire format changes.

### An unsubscribed callback is no longer kept alive

Each of the removals below used `s = append(s[:i], s[i+1:]...)`. It shifts
the elements after `i` left and shortens the slice, but leaves the old last
element in the backing array, where the slice still reaches it. Removing the
newest subscription leaves the removed callback itself there, so the
callback and everything its closure captured - an update it was handed, a
buffer, a connection - stayed alive until a later subscription took the
slot. They now use `slices.Delete`, which clears the vacated slot:

- `crdt/doc.go`: the `OnUpdate`, `OnAfterTransaction` and `OnSubdocs`
  unsubscribes.
- `crdt/abstract_type.go`: the `ObserveDeep` unsubscribe.
- `crdt/yarray.go`, `crdt/ymap.go`, `crdt/ytext.go`: the `Observe`
  unsubscribes.
- `crdt/yxml.go`: the `YXmlFragment.Observe` and `YXmlElement.Observe`
  unsubscribes, and `DeleteAttribute` on an element not yet in a document.
- `crdt/search_marker.go`: the two drops of a search marker, which holds its
  item.
- `crdt/idmap.go`: the merge of two attribution ranges, which hold their
  attributes.
- `persistence/memory.go`: `MemoryPersistence.DeleteSnapshot`, whose
  snapshots hold their state.
- `provider/client/client.go`: the `OnStatus` unsubscribe.

One removal of the same form is left: `attrState.del` in `crdt/ytext.go`,
whose keys belong to one text operation and go with it.

## v1.55.1-sami.33

This release stops a room from keeping the peers that parked something and
left, and adds the method that lets it. There are no wire format changes.

### A peer that leaves is forgotten as the origin of what it parked

A document that discards refused drains (`SetDiscardRefusedDrain`) records
the origin of the apply that parked each struct and delete range, so that a
discard can name its senders. The WebSocket server applies a peer's frames
with the peer as their origin, so the record kept each peer that parked
something, with its connection and buffers, for as long as what it parked
stayed parked: about 24 KB a peer, measured, and up to 2×4,096+16 peers in a
room whose parked ranges are capped at 4,096, close to 200 MB.

`Doc.ForgetParkedOrigin(origin)` drops an origin from the record; what it
parked stays parked, and a later `DrainDiscardedError` does not name it. The
server calls it as a peer leaves its room. A server that closes a discard's
senders closes the same peers as before, since a peer that has left has
nothing left to close; it is handed only the senders still connected.

## v1.55.1-sami.32

This release adds one read method to the apply check's view. There are no
wire format changes, and a check that does not call it behaves as before.

### Which run of the apply check judges the drain

A document's apply check (`crdt.WithApplyCheck`) runs at most twice on one
remote apply: on the update, before the drain of the pending queue, where
the update changed the document, and on the drain, where the drain landed
something an earlier apply parked. Both runs received the same origin and a
view, so a check that judges them differently could only count runs, and an
apply whose update changed nothing - the document held all of it, or its
structs only parked - has one run, the drain's.

`ApplyView.Drained` now says which run the check is in: false on the
update's, true on the drain's, for V1 and V2 applies and sync step 2 alike.

## v1.55.1-sami.31

This release fixes two things v1.55.1-sami.27 added, and a test of
v1.55.1-sami.26's `AnswerOnceStored` change that read a relay before it had
arrived. There are no API or wire format changes.

### The record of who parked each delete range is bounded

On a document that discards refused drains, the record of who parked each
delete range kept a set for each apply that newly parked a range, and its
prune kept every set the pending deletes still overlapped. Frames that each
park a range next to those already parked compact into one pending range,
but each added a set, so the record grew with every frame - 50,000 one-clock
frames kept 50,000 sets for one parked range - and every commit past its
bound walked all of it. It now keeps one set per sender, compacted as the
pending deletes are and cut to what they still hold; where the sets of
several senders still cut the pending ranges finer, it keeps each pending
range under one of them. After every apply it holds at most twice the parked
ranges plus 16. A discard still names a sender for each range it discards
that one was recorded for, but where several senders parked parts of one
range it can name only one of them.

### The map key a parked struct holds is in the queue's figure

`PendingStats.ContentBytes` left out the map key of a parked struct. A
struct with no origin - the first write of a key - holds its key from its
decode on, as long as its sender made it, so the figure missed those keys.
It now counts each parked struct as `ApplyBudget.Bytes` does, its map key
included.

### A test that read a relay before it arrived

Two `AnswerOnceStored` tests of a frame that commits nothing read the relay
of another peer's commit once that commit's store had begun. The store
begins in the commit, and the relay goes out only once the apply has
returned, so on a loaded runner a test could read before the relay arrived:
on GitHub's runner, with Go 1.23 under the race detector, one read an empty
document. They now read until the relay has arrived. Only tests change.

## v1.55.1-sami.30

This release changes only tests. There are no library, API or wire format
changes.

### `crdt`'s race run fits its CI step

The CI runs `go test -race -timeout 120s ./...`. With Go 1.23 on GitHub's
runner, `crdt` took up to 124 s of it, 74 s of that in the tests the series
base adds. Under the race detector those tests now run smaller: a fifth of
their rounds, seeds and corpus cases; a fifth of the chained list the
conflict-scan tests count against, or an eighth of the scan bound where their
scans must pass it; and, in the delete-set allocation test, an eighth of each
delete set under an eighth of the default pending cap, measured once. Each
still checks what it checks at full size, and without the race detector every
test runs as before.

## v1.55.1-sami.29

This release fixes a close code still lost to a peer that reads slowly. There
are no API or wire format changes.

### A close code that reaches a peer still reading when the wait ends

The server writes a close frame and waits up to five seconds for the peer's
own (v1.55.1-sami.15). Writing the frame returns once it is in the socket's
buffers, which can hold megabytes of what was written before it, so a browser
applying a large state, or one on a slow link, can reach the frame after those
five seconds. The server then closed the socket while the browser was still
sending awareness, which reset the connection and discarded what the browser
had not yet received, the close frame among it, so it reported 1006 (abnormal
closure) and not the code.

When the five seconds pass, the server now shuts the connection's write side,
which sends what the buffers hold and then the end of the stream, and reads
and drops what the peer still sends until the peer closes its side,
`PeerWriteTimeout` passes, or the server shuts down; only then does it close
the socket. The peer leaves its room when the five seconds pass, as before, so
meanwhile it holds only its socket. The close for a cancel cause that names a
close code ends the same way.

## v1.55.1-sami.28

This release adds a value limit to the decodes of an update outside an
apply, and a server option that sets one for a read-only peer's SyncStep2.
There are no wire format changes, and the existing functions behave exactly
as before.

### A value limit for the scratch decodes

`DocContainsUpdateV1`, `DiffUpdateV1` and `HeldStructsDifferV1` each decode
the whole update into a scratch document before they compare or cut it. A
document's apply budget (`WithApplyBudget`) bounds what an apply decodes, but
not these: the scratch document has no budget, so a frame dense in values
costs whatever it holds. `DocContainsUpdateV1Limit`, `DiffUpdateV1Limit` and
`HeldStructsDifferV1Limit` take a last argument, `values`: the decode stops
past that many values, counted as `ApplyBudget.Decoded` counts them, before
the value past it is built, and returns an error wrapping `ErrValueLimit`. A
limit below zero bounds nothing, which is what the existing functions pass.
The three functions keep their signatures, so code that holds one as a
function value still compiles.

### A value limit for a read-only peer's SyncStep2

On a Hocuspocus-framed connection, a read-only peer's SyncStep2 is answered
SyncStatus(1) when the room already holds all of its update, and deciding
that decodes the whole update with `DocContainsUpdateV1`, outside any apply.
`Server.ReadOnlySyncStep2MaxValues`, when positive, stops that decode past
that many values (`DocContainsUpdateV1Limit`), before the value past it is
built, and the step is answered 0, as one that does not decode is. Set it to
the value limit of the room's applies. 0, the default, bounds nothing.

## v1.55.1-sami.27

This release bounds parked delete ranges as parked structs are bounded, and
reports the content bytes of the pending queue. There are no wire format
changes, and a document that sets neither new option behaves as before.

### A delete range is judged where it parks

A delete range past what a document holds of its client parks until the
client's structs arrive, whoever sent it. `ApplyBudget.MayParkDeletes`, when
set, is asked for each client a range of the update would park under, only
when one would park, so an apply that parks nothing pays nothing. When it
answers false the apply is refused with `ErrParkedDeleteRefused` and taken
back whole, as every refusal of a bounded document is.

### A cap on parked delete ranges of their own

Parked ranges were capped only by `WithMaxPendingItems`, the cap sized for
parked structs. `WithMaxPendingDeleteRanges` (and
`Server.MaxPendingDeleteRanges`) caps them apart: an update that would grow
them past it is refused with `ErrPendingCap` before anything changes, and a
resend of ranges already parked is admitted.

On a document that discards refused drains, the record of who parked each
range kept a copy of every parked set per apply, so a frame sent again and
again grew the heap while the parked ranges stayed the same. It now keeps
only what each apply newly parked, so the same frame sent again records
nothing; frames that each park a new range still grew it, until
v1.55.1-sami.31 bounded it by the parked ranges.

### The content bytes the queue holds

`PendingStats.ContentBytes` is the content bytes the parked structs hold now,
counted as `ApplyBudget.Bytes` counts a struct's content; the map key is left
out (v1.55.1-sami.31 counts it). A caller that charges a room for its queue
reads it after each apply, rather than summing what each apply added, since
drains, merges and discards take content out of the queue.

## v1.55.1-sami.26

This release changes what `Server.AnswerOnceStored` answers in two cases,
and adds one opt-in option of the WebSocket server. There are no wire format
changes, and a server that sets neither option behaves exactly as before.

### A frame that commits nothing takes the verdict of the store in flight

Under `AnswerOnceStored` the answer to a frame waits until the room's
persistence has stored the commit the frame made. A frame whose apply commits
nothing - a `SyncStep2`, a resend, the reply to `ResyncPeer`, or a read-only
peer's `SyncStep2` - was answered as soon as every answer before it was. But
what such a frame carries can be in the room only because another commit put
it there: the same peer's earlier frame, or another peer's, whose store was
still running. When that store then failed, the frame had been answered 1,
and a client that keeps an edit until it is answered applied dropped an edit
no store holds.

Each room instance now numbers every commit its persistence is handed, of
any origin, and every answer of 1 waits until the store of each commit
numbered by the time the answer was decided is known: the frame's own commit
when it made one, and the newest store still running when it made none.

### After a commit that was not stored, every answer is 0

Once a commit of a room instance was not stored, every answer the instance
sends after is 0, whatever frame it answers and whatever store that frame
waited for: the room holds content no store holds, and any frame may carry
it. A room loaded again is a new instance and starts clean. A server whose
adapter fails a store only alongside failing the room loses nothing by it; a
coalesced batch whose write failed counts as not stored even if a retry
stores it later.

### `Server.ReadOnlySyncStep2MaxBytes`

A read-only peer's `SyncStep2` is answered 1 when the room holds all of it,
which ygo decides by decoding the whole update into a scratch document. No
`OnPeerUpdate` hook sees a read-only peer's update, so nothing a hook sets
bounds that decode. With `ReadOnlySyncStep2MaxBytes` set, a `SyncStep2` whose
update is longer than it is answered 0 without being decoded, under Sync and
SyncReply alike. A client that keeps rows until such a frame is answered 1
keeps them. 0, the default, decodes every one, as before.

The test that the relay to the room's other peers does not wait for the
store now reads the other peer's frames until the relay arrives, within 5 s,
rather than up to the reply to one ping, which could come first.

## v1.55.1-sami.25

This release fixes whom the frame that fills a gap is relayed to under
`Server.RelayIntegratedOnly`, and adds the field of `crdt.ApplyOutcome` that
decides it. There are no wire format changes, and a server without the option
behaves exactly as before.

### The frame that fills a gap reaches its own sender too

Under `RelayIntegratedOnly` a frame whose structs park in the room is relayed
to nobody, and the frame that fills their gap is relayed with what the drain
of the room's pending queue landed with it. That relay went to every peer but
the sender of the filling frame, as every relay does. But the sender lacked
the parked content as much as the others did, since no peer was ever sent it:
the room and its other peers then held the parked edit, and the sender did
not, until it next reconnected.

The relay now goes to the sender too when the drain landed something. The
sender receives its own edit back with it, which a Yjs client applies as a
no-op. A frame whose drain landed nothing is relayed to the other peers only,
as before, and the part that integrated of a frame whose apply fails partway
follows the same rule.

The server reads `crdt.ApplyOutcome.Drained`, which says whether the drain
that ends the apply integrated a struct an earlier apply parked or applied a
deletion one parked. A drain the document took back landed nothing. Only an
apply of `ApplyUpdateV1Outcome` looks for it, and it stops looking once it
has found something.

The relay frame is also built once now, in one buffer of its exact length.
It was copied twice more on its way, through `sync.EncodeUpdate` and the
pooled encoder, and the encoder's pool then kept a buffer as long as the
update.

## v1.55.1-sami.24

This release changes what the apply check costs, and nothing it does. There
are no API or wire format changes.

### The apply check costs what each apply touched

A document with an apply check (`crdt.WithApplyCheck`, `Doc.SetApplyCheck`)
decides for each remote apply whether the apply changed the document, which
is when its check runs, and whether the drain of the pending queue that ends
the apply landed anything, which is when the check runs again. Each answer
was a walk of every client the document holds, made on every apply whatever
the check then answered, so the cost of one keystroke grew with the number of
clients that ever wrote to the document.

The apply now reads its delete set and the clocks of the clients it added or
parked a struct for, which are the only clients whose clocks it can have
moved. A drain that finds neither parked structs nor parked deletes lands
nothing, so it is not judged; a drain that finds either is judged as before.
The check is called for the same applies and the same drains as before, sees
the same state and refuses the same updates.

## v1.55.1-sami.23

This release adds one opt-in document option. There are no wire format
changes, and a document that does not set it behaves exactly as before.

### What is parked is not in the state until it lands

A document parks a struct that waits for one it lacks, and a deletion of a
struct it lacks, in its pending queue, and until now every encode of its
state carried them, as Yjs's does: a joiner answered with the room's state,
a copy loaded from it, or a reader of an update log's base then held content
the room had not landed, and parked it too.

`Doc.SetParkedOutOfState(true)` leaves the queue and the pending deletes out
of `EncodeStateAsUpdateV1` and `EncodeStateAsUpdateV2`, out of
`SplitStateAsUpdateV1` (the answer to a sync step 1) and out of the base an
update log records, so each carries the document's integrated structs and
deletions only. `ApplyReport.StateBytes` counts the same state: a park adds
nothing to it, and the drain that lands a parked struct counts it as an
append to the store. What is parked is kept: a later update that fills its
gap still drains it, and that commit's update carries it. `Doc.PendingStats`
and `ApplyReport.Structs` still count it, as memory the document holds, so a
caller weighing the encoded state reads `StateBytes` or `StructCount`, and
one weighing what the document holds adds `PendingStats`. `Clone` copies the
setting, and the WebSocket server's `StateAnswerInfo.Structs` leaves parked
structs out of an answer's weight under it. Set it before the document is
handed to any reader.

## v1.55.1-sami.22

This release adds one opt-in document option and the error it returns.
There are no wire format changes, and a document that does not set the
option behaves exactly as before.

### A refused drain is discarded, not parked again

A document with a scan bound, a budget or an apply check takes back a drain
of its pending queue that fails on its own: its apply check refuses what the
drain landed, its scans pass their allowance, or its splits pass the split
budget. The update that filled the gap stands, and the backlog is parked
again whole, so every later update that fills the same gap runs into the same
refusal, and nothing tells the backlog's senders that their content will not
land.

`Doc.SetDiscardRefusedDrain(true)` discards instead what the fill released:
every parked struct whose dependencies the store now holds, or another such
struct supplies - what a drain run to its end would have integrated, read
from the clocks alone - and every pending delete range, or the part of one,
below the clocks the store and those structs reach. What the fill did not
release stays parked. The update that filled the gap stands as before, and
the apply returns a `*crdt.DrainDiscardedError` with what it discarded
(`Structs`, `Ranges`), what the drain's scans passed (`Scanned`), why the
drain was taken back (`Cause`), and `Senders`: the origins of the applies
that parked what was discarded, each comparable origin once. The document
records those origins at each commit that parks something while the option
is on, so a park made before it was set names nobody. The error wraps
`ErrApplyCheckDrain`, so the WebSocket and HTTP providers still answer and
relay the update as applied, and a server can close each sender
(`errors.As` on the apply's error) so its client sends the content again on
reconnect.

## v1.55.1-sami.21

This release adds one read-only function to `crdt`. There are no wire format
changes, and nothing changes for a caller that does not use it.

### Did two documents write the same clocks?

An apply skips every struct at a (client, clock) the document already holds,
as Yjs does: such a struct is taken to be a resend. When two documents write
under one client ID, the second one's structs at clocks the room already
holds are dropped without a word.

`crdt.HeldStructsDifferV1(doc, update, client, from)` reports whether the V1
update carries a struct of `client`, at a clock from `from` on, that differs
from what `doc` holds at the same clock: its content unit (a UTF-16 unit of a
string, a value of an array, or a whole embed, format, binary, type,
subdocument or move), its origin, its right origin, or, for a unit placed by
its parent rather than by origins, its parent or its key. Structs cut at other
clocks do not differ by that alone, since a unit past a struct's first clock
has the unit before it as its origin. A struct `doc` does not hold, past its
clock or parked in its pending queue, is not compared; neither is a GC struct,
nor the content of a unit either side holds as deleted content, whose length,
origins, parent and key still are. So where the document has collected
deleted text, a second writer with the same origins but other content there
reports no difference; comparing content the document no longer holds would
report one for an honest client whose own text another client deleted.

The update is decoded whole, as `DocContainsUpdateV1` decodes it, without
integrating it; then, under the document's read lock, each struct of the
client is found by a binary search and compared unit by unit with what the
document holds. An update that does not decode returns an error wrapping
`ErrInvalidUpdate`.

## v1.55.1-sami.20

This release adds one opt-in option of the WebSocket server, an optional
persistence interface it reads, and two methods that act on one peer: one
closes it, the other asks it for its state again. There are no wire format
changes, and a server that does not set the option behaves exactly as before.

### An edit is answered applied once it is stored

Until now a peer was answered `SyncStatus(1)` as soon as the room applied its
update, before the room's persistence worker had stored it. A client that
keeps an edit until it is answered applied then dropped it, and when the store
failed, or the server stopped first, the edit was in no stored copy of the
room and in no client that would send it again.

`Server.AnswerOnceStored`, on a server with persistence, holds that answer
until the room's persistence has stored the commit the update made, and
answers 0 when it was not stored: the adapter call that took it returned an
error or panicked, or an adapter that implements the new
`PersistenceAdapterStored` says it did not store it. The client keeps the edit
and sends it again. Only the answer waits: the update is relayed to the
room's other peers as soon as the room applies it, as without the option. A
frame whose apply changed nothing is answered as soon as every answer before
it is, so each peer's answers still go out in the order its frames arrived,
and the answers to the frames one coalesced write stores
(`PersistCoalesceWindow`) wait for that write. On a server without
persistence nothing stores an update, and the option changes nothing.

`PersistenceAdapterStored.StoreUpdateStored` is `StoreUpdateContext` that
also says whether the update is stored once the call returns, for an adapter
that can return nil for an update it dropped (one of a room it has given up
on, say). Under `AnswerOnceStored` the worker calls it in place of
`StoreUpdateContext` and `StoreUpdate`; without the option it is never called.

### Closing one peer, and asking one for its state again

`Server.ClosePeer(origin, code, reason)` closes the peer whose updates carry
`origin` as their transaction origin, the `PeerUpdateInfo.Origin` an
`OnPeerUpdate` hook is handed, from any goroutine, and reports whether it was
an open peer of the server. A code `ServeHTTP` would not send closes with 4205
"Reset Connection", as a hook's refusal does, and nothing the peer sends from
then on lands. Under `AnswerOnceStored` the close goes out after the answers
the peer is owed for the frames it sent before the call, so the client reads
those answers first.

`Server.ResyncPeer(origin)` sends that peer the room's `SyncStep1`, the room's
state vector, and reports whether it was an open peer of the server. Its
provider answers with a `SyncStep2` carrying what it holds and the room
lacks, which the room applies and answers as any other update. So a server
that answered a frame not applied because part of it parked
(`AnswerParkedNotApplied`), and later sees the room land that part, can have
the client send its state again and be answered applied. It is safe from any
goroutine, with the room's document locked too: the state vector is read on a
goroutine of its own once the document's lock is free. Under
`AnswerOnceStored` the `SyncStep1` goes out after the answers the peer is owed
for the frames it sent before the call.

## v1.55.1-sami.19

This release adds two opt-in options of the WebSocket server and the apply
function they read. There are no wire format changes, and a server that sets
neither option behaves exactly as before.

### A frame that parks is not treated as landed

An update a peer sends can carry structs the room cannot integrate yet: their
client's earlier clocks, or an item they name, have not reached the room. The
room parks them in its pending queue until the update that fills the gap
arrives. Until now the server relayed such a frame to the room's other peers
as it was sent, so they parked it too, and answered the sender
`SyncStatus(1)`, so a client that keeps an edit until it is answered applied
dropped it, though the room had not landed it.

`Server.RelayIntegratedOnly` relays each peer update as what its apply
integrated instead: the commit's own update, the bytes the room's `OnUpdate`
observers are handed. A frame that only parked is relayed to nobody; the frame
that fills its gap is relayed with what the room's drain of the queue landed
with it, so the other peers receive the parked structs once the room holds
them; a frame the room already held relays nothing, as before; and a frame
whose apply fails partway relays what it integrated, without what it parked.
Updates the cluster relay delivers are relayed as before.

`Server.AnswerParkedNotApplied` answers `SyncStatus(0)` for a peer update the
room applied but left part of parked. What did integrate stands and is
relayed. The client keeps the edit and sends it again, and once the room holds
it the room answers 1.

Both read `crdt.ApplyUpdateV1Outcome`, which is `ApplyUpdateV1Held` with an
`ApplyOutcome`: `Integrated` is the commit's update, encoded for the caller
when the document has no `OnUpdate` observer, and `Parked` says whether the
update stood with a struct it carries, or a clock it deletes, past the clocks
the store holds of its client - parked, merged into a struct the queue held,
or left out by a drain the document took back. To report it the function scans
the update's structs and delete set once more, without decoding their
content. A server with neither option applies through `ApplyUpdateV1Held`, as
before.

## v1.55.1-sami.18

This release adds one field to `provider/websocket.PeerUpdateInfo`. There are
no wire format changes, and a hook that does not read it behaves exactly as
before.

### The connection an update arrived on

`PeerUpdateInfo.Context` is the context of the request `ServeHTTP` served the
peer's connection on, with the values the embedder put on it: the context
`Server.OnTokenAuthContext` receives. An `OnPeerUpdate` hook can now tell
apart the connections of one room that send updates, for example to judge an
update by what its connection was given when it was admitted. Nothing on the
context names the connection unless the embedder puts it there, and, as for
`OnTokenAuthContext`, neither a client disconnect nor `Shutdown` cancels it
while the hook runs; only a cancel the embedder put on `r.Context()` does.

## v1.55.1-sami.17

This release adds one opt-in document option. There are no wire format
changes, and a document that sets no check behaves exactly as before.

### A check of what a remote update leaves the document holding

An update's bytes do not show what it does to a document: where each item
lands, and what a deleted format item leaves formatted, depend on what the
document already holds. A bound on the document's shape can therefore only be
measured after the update integrates, and by then the update had committed,
its observers had run and it had been relayed.

`crdt.WithApplyCheck` and `Doc.SetApplyCheck` set a check that runs after a
remote apply integrates and before its transaction commits. It receives the
apply's origin, so an owner can pass its own loads without measuring them, and
an `ApplyView` of the document as the update left it. An error refuses the
update: the apply is rolled back whole, as every refusal of a bounded document
is, so the document is left byte for byte as it was, no observer fires and
nothing is relayed, and the apply returns a `RefusedUpdateError` wrapping
`ErrApplyCheck` and the check's own error.

The drain of the pending queue is judged on its own. What it lands was parked
by other updates, under client IDs no peer has to prove are its own, so
refusing the update that fills their gap would let one peer have every such
update refused. A refusal of the drain takes back the drain alone: the update
stands and commits, and the apply returns an error wrapping
`ErrApplyCheckDrain` and the check's error, which is not a
`RefusedUpdateError`. The parked structs are parked again, and each later
apply that retries them is checked again and stands.

The providers read a refused drain the same way. In `provider/websocket`, the
peer that sent such an update is answered `SyncStatus(1)` and the update is
relayed to the room's other peers, so its client does not hold an edit that
landed as unsent and send it again. An `OnPeerUpdate` hook's `apply` returns
the error, and the peer is still answered as applied. An update the cluster
relay delivers goes out to local peers and `Inject` returns no error. The HTTP
provider answers 204. What the drain would have landed is neither applied nor
relayed.

A check that panics has the apply, or its drain, taken back the same way, and
the panic then reaches the caller once the transaction has committed and the
document's lock is released.

The check runs under the document's write lock, which every content read of
the document's types takes, so it reads through the view: `TextString`,
`TextDelta`, `MapGet`, `MapEntries`, `ArraySlice` and `ChangedTypes` take no
lock and fill no cache, the view holds no transaction to write with, reads only
its own document, and reads nothing once the check has returned. The check
runs once for each remote apply that changes the document and once more for a
drain that lands parked content, so it must cost in proportion to the change.
A document with a check is a bounded document: it applies every remote update
whole or not at all, and refuses a remote update carrying a subdocument or a
move.

## v1.55.1-sami.16

This release rewrites one test comment that named an issue in a tracker
outside this repository. No code, API, wire format or test name changes.

### A comment that named an issue a reader cannot open

The `provider/websocket` test that checks a large state fits the per-peer
write queue said its 1.22 MB figure came from a numbered issue in a tracker
a reader of this repository cannot open; it now says the figure is measured.
The constant it stands over, 1,220,000 bytes, and the test's name are
unchanged.

## v1.55.1-sami.15

This release fixes a close code lost on its way to a peer that was still
sending. There are no API or wire format changes.

### A close code that reaches a peer still sending

The server closes a peer with a code when `OnPeerUpdate` or `OnStateAnswer`
refuses it (with a `PeerClose`'s code, or 4205), when its token auth fails,
and when it sends a malformed sync message on Hocuspocus framing. It wrote the
close frame and closed the socket straight after. A browser that had sent
frames the server had not yet read, such as awareness it sends while it
applies a large SyncStep2, had them arrive at a closed socket. That resets the
connection, and the reset discards whatever the browser had not yet received,
the close frame among it, so the browser reported 1006 (abnormal closure) and
not the code. A client that tells refusals apart by their code, to stop
retrying a permanent one or to back off a transient one, could not tell them
apart.

The server now does the WebSocket closing handshake: it writes the close
frame, reads and drops what the peer sends until the peer's own close frame
arrives, then closes the connection. A peer that has not answered within five
seconds is closed anyway. That leaves a peer still reading through frames
queued ahead of the close time to reach it, and keeps a peer that never
answers, with its place in its room, for five seconds at most. Frames for a
peer being closed are dropped meanwhile, since nothing after the close frame
is written, so the room's broadcasts cannot fill its write queue or its
`PeerWriteQueueBytes` budget and close it as a slow peer before it answers. A
close frame that cannot be written within `PeerWriteTimeout` closes the
connection at once, as before.

The close for a cancel cause that names a close code, which an embedder sends
by cancelling `ServeHTTP`'s request context, and the close the server writes
at once when the peer's write queue is full had closed the socket straight
after the frame as well. Both now do the same handshake, and the frames still
queued behind such a close are dropped as soon as it is written. While the
server waits for a peer's answer, it drops what the peer sends as it reads it,
through a small buffer, so a peer cannot make it hold a frame as large as
`MaxMessageBytes` for nothing.

## v1.55.1-sami.14

This fork release fixes a merge that let a struct parked over clocks a
document holds take those clocks, and cuts the answer to a SyncStep1 in a
room holding parked structs or deletions from the room's own structs, as
v1.55.1-sami.12 cut every other room's. There are no wire format changes.

### A struct parked over clocks a document holds

**Who is affected: stores that merge the updates a document took, and
documents that hold a struct parked over clocks they hold.** A merge in which
no two insertions claim one clock returns the same bytes as before.

A struct that names a struct the document lacks parks until that struct
arrives, even when the document holds the struct's own clocks, as in Yjs.
`MergeUpdatesV1` and `MergeUpdatesV2` kept, on each clock, the struct that
started first and was longest, so such a struct took the clocks from the
structs that held them. A reader of the merge parked it again, and everything
of its client after it. A stored log of 1,000 keystrokes and one
1,000-character update of that kind read back as 3 characters.
`EncodeStateAsUpdateV1`, `EncodeStateAsUpdateV2` and `SplitStateAsUpdateV1`,
which merge a document's parked structs into its state, read the document
that applied that log back as 3 characters as well.

Where the struct the old rule keeps names another origin, right origin,
parent or key than the struct the earliest update carried on that clock, the
two are different insertions, and the earlier update's struct is now kept.
The other keeps only the clocks past it, as an apply of the updates in order
integrates only those. The log above now reads back as 1,000 characters
through the merge and through each of the three.

A merge cannot tell which struct a document integrated, so a log that stores
the update after the first 3 keystrokes and ahead of the other 997 still
merges to 3 characters. A document that applies that log in order holds all
1,000 and parks the struct; its encoded state, in V1 and V2, and the split of
it now read back as 1,000 characters, where they read back as 3.

### The answer to a join in a room holding parked structs

v1.55.1-sami.12 cut a room holding parked structs or deletions from its
encoded state with `crdt.SplitUpdateV1`, which decodes every struct of that
state, because what the room parks reaches the state through a merge of its
own. `crdt.SplitStateAsUpdateV1` now cuts such a room from its own structs
too: it writes each parked struct as `EncodeStateAsUpdateV1` merges it into
the state, cut at its client's clock in the room, reads back only those, and
merges them among themselves. The answer is the same bytes, and what it
allocates for parked structs grows with what the room parks, not with its
structs. `EncodeStateAsUpdateV1` and `EncodeStateAsUpdateV2` cut each parked
struct the same way before the merge, which leaves the state they return the
same bytes.

Measured on a room of 1,000,000 one-character structs, each typed at the
front, holding one parked struct, three runs a side, one answer cut into
updates of at most 65,530 bytes; the peak is of heap above the room, sampled
every 2 ms:

| | v1.55.1-sami.13 | this release |
| --- | --- | --- |
| allocations per answer | 6,005,774 to 6,005,994 | 683 to 735 |
| bytes allocated per answer | 843.8 to 844.4 MB | 8.4 to 9.0 MB |
| peak heap above the room | 464.3 to 473.5 MB | 8.4 to 9.0 MB |
| updates in the answer | 108 | 108 |

The same room with nothing parked takes 618 to 685 allocations of 8.4 to
9.0 MB in v1.55.1-sami.13. Grown to 1,100,000 structs, past the 2^20 structs
an update's decode accepts, the room with one struct parked was refused with
`crdt: invalid update`; it is now answered in 119 updates.

The documentation of `Server.OnStateAnswer` and `StateAnswerHook` no longer
says that such a room decodes its state whole into a merge store.

### How the output was checked

`TestUnit_SplitStateAsUpdateV1_MatchesTheSplitOfTheEncodedState` compares
`SplitStateAsUpdateV1` with the split of the encoded state byte for byte over
15 rooms, five receivers each and a sixth for each room holding parked
structs or deletions, and three update sizes. Seven of the rooms hold parked
structs or deletions: parked structs and deletions, structs and deletions
parked behind a clock gap, parked map entries and a parked nested map, and
four rooms each holding a struct parked over clocks it holds.
`TestUnit_SplitStateAsUpdateV1_AReceiverEndsHoldingWhatAParkedRoomHolds`
applies the answer to an empty document for each of the seven and requires
the room's state vector, content and parked clocks, with nothing parked
before the last update; it replaces
`TestUnit_SplitStateAsUpdateV1_CutsARoomHoldingParkedStructsFromItsEncodedState`.
`TestUnit_PendingQueue_HoldsEachClockOfAClientOnce` checks what the merge of
the parked structs relies on: the pending queue holds each clock of a client
once. `TestUnit_EncodeStateAsUpdate_ParkedOverHeldClocks`,
`TestUnit_MergeUpdates_ParkedOverHeldClocksReadsBackWhole` and
`TestUnit_EncodeStateAsUpdate_StructStoredAheadOfTheKeystrokesReadsBackWhole`
check the merge and the reads above.

## v1.55.1-sami.13

This release adds one method to `Doc`. There are no wire format changes, and
nothing that exists changes.

### How many clients a document holds structs from

`crdt.Doc.ClientCount` is how many clients the document holds structs from.
What a document costs follows its clients as well as its structs, and a peer
chooses its own client ID. The same 100,000 one-character structs, each typed
at the front, are a 683,494-byte state whose encoding allocates 3.9 MB when
one client wrote them, and a 1,166,983-byte state whose encoding allocates
30.0 MB when each came from a client of its own. `StructCount` is 100,000 for
both.

A client counts from the first of its writes that integrates, and stays
counted when its content is deleted and collected. A client that has only
deleted is not counted, nor is a client whose every struct is parked, and a
subdocument's clients are counted by its own `Doc`. The count is the number
of clients `StateVector` returns.

`ClientCount` takes the document's read lock, so call it outside `Transact`.
It allocates nothing and takes the same time however many clients the
document holds.

## v1.55.1-sami.12

This fork release cuts a room's answer to a SyncStep1 from the room's own
structs. There are no wire format changes: every frame of an answer carries
the bytes it carried in v1.55.1-sami.10.

### What an answer cost

`sync.EncodeSyncStep2Split` cut a room's state by encoding it with
`crdt.EncodeStateAsUpdateV1` and handing the bytes to `crdt.SplitUpdateV1`,
which decoded them back into an item per struct, then encoded each struct
twice to size it and once more to place it. For a room of 20,000 characters
typed into the middle, one answer took 80,328 allocations of 9.133 MiB and
11.5 ms of CPU time.

### What it costs now

`crdt.SplitStateAsUpdateV1` cuts the same series from the document's own
structs, under the document lock: it writes each struct once, into the update
being packed, as the decode of the encoded state would have read it, and
`sync.EncodeSyncStep2Split` calls it. The same answer takes 98 allocations of
1.585 MiB and 2.7 ms of CPU time.

Measured with `BenchmarkJoinAnswer_FragmentedRoom` and
`BenchmarkJoinAnswer_MixedRoom`, which time the server's peer handling one
SyncStep1 and queueing the frames that answer it, 10 samples a side,
alternating, y-websocket framing, on a shared two-core machine; CPU time is
the process's user and system time across the same loop:

| | v1.55.1-sami.10 | this release |
| --- | --- | --- |
| 20,000 characters typed into the middle | | |
| allocations per answer | 80,328 | 98 |
| bytes allocated per answer | 9.133 MiB | 1.585 MiB |
| CPU time per answer | 11.5 ms | 2.7 ms |
| frames, and their bytes | 7, 347,056 | 7, 347,056 |
| 16,000 small structs: map entries, XML, formatted text | | |
| allocations per answer | 107,320 | 5,154 |
| bytes allocated per answer | 9.107 MiB | 1.924 MiB |
| CPU time per answer | 13.1 ms | 3.6 ms |
| frames, and their bytes | 6, 287,270 | 6, 287,270 |

The single SyncStep2 that v1.55.1-sami.3 replaced with the split, queued
through the same peer, takes 8 allocations of 1.03 MiB and 1.4 ms for the
first room, so the split answer still costs about twice its CPU time.

### Rooms holding parked structs

A room holding parked structs or deletions is still cut from its encoded
state, by `SplitUpdateV1`: what it parks reaches the state only through a
merge of its own, which the walk over the room's structs does not repeat, so
its answer costs what it cost in v1.55.1-sami.10. Both cuts place the structs
with the walk v1.55.1-sami.7 made linear, so a room whose structs chain
across clients costs neither of them work that grows with the square of its
clients.

### How the output was checked

`TestUnit_SplitStateAsUpdateV1_MatchesTheSplitOfTheEncodedState` compares
the two cuts byte for byte over nine rooms, five receivers and three update
sizes. The rooms hold typed text with and without deletions, interleaved
clients, a struct whose origin is another client's, structs longer than an
update, maps, nested types and XML, values the decode reads back as other Go
types, parked structs and deletions, and collected content.
`TestUnit_SplitStateAsUpdateV1_CutsARoomHoldingParkedStructsFromItsEncodedState`
checks that a room holding parked structs is answered with the split of its
encoded state, which the walk over its own structs does not produce, and that
a receiver applying that answer holds the room's text and state vector and
parks what the room parks. Two tests bound the walk's work on 4,000 chained
clients, one over decoded structs and one over a room's own.

### Also

`crdt.SplitUpdateV1` reads a struct's dependencies as its encoding names
them: cut at the receiver's clock, a struct names the clock before the cut as
its origin, and no parent. For an update already cut at the receiver's state
vector, as `EncodeStateAsUpdateV1` writes one, the series is unchanged. Given
a whole update and a state vector, it now sends such a struct without waiting
for the origin of the struct it was cut from, which the receiver does not wait
for either.

The documentation of `Server.OnStateAnswer` and `StateAnswerHook` says what
one answer holds: every frame of the room's state at once, and, in a room
holding parked structs or deletions, that state decoded whole into a merge
store before it is cut.

## v1.55.1-sami.11

This release adds one field to the apply report. There are no wire format
changes, and a document that sets no report callback behaves exactly as
before.

### The bytes each apply adds to the encoded state

`crdt.ApplyReport.StateBytes` is the bytes the apply's transaction added to
the document's encoded state, as `EncodeStateAsUpdateV1(doc, nil)` measures
it. An owner that encodes a room once and then adds each report's
`StateBytes` holds the state's length or more, and can refuse an update that
would take a room past a state cap without encoding the room again.

`Bytes` does not answer this: it is the content the budget charges, and a GC
struct or a split half adds state with no content. The bytes an update logs do
not answer it either, and they fell short of the state exactly where an owner
needed them: 24 frames of 900 KiB, each parked behind a gap of its own client,
fired no update and logged nothing while the encoded state reached 22,119,318
bytes; and a 100,000-character run with every other character deleted logged
291,366 bytes against an encoded state of 1,019,797, because each delete's
splits add item headers no update carries. On rooms of those shapes the report
gives 22,118,664 and 725,230 bytes, each the encode's growth to the byte.

It is a signed delta, below zero for an apply that leaves the state smaller: a
delete's content is written as its length once the commit collects it, split
halves merge back, and a parked struct a drain drops leaves the queue. A total
that could only grow would hold every deleted byte against a room for good.

It is counted as the apply makes each change rather than by encoding the
document, which costs 53.0 milliseconds on a 494,309-struct room. On the test
pod a keystroke on that room applies in 4.3 microseconds with the report
against 2.2 without, and in 4.0 with 100,000 structs parked; the first apply to
find a pending queue reads what it holds once, 2.6 milliseconds for those
100,000 structs.

The contract is cumulative, not per apply. The encode writes the state
directly while nothing is pending, with no struct and no delete parked
(`Doc.PendingStats`), and otherwise merges the parked parts into the
document's own encoding, and the two forms write two classes of value at
different lengths. An integer outside int32 that a float32 holds exactly,
such as 2^40, is 9 bytes in the direct form and 5 merged. An integer in an
embed or format value that a float64 rounds up to the next power of ten, such
as 9999999999999999, is its digits in the direct form and a digit longer
merged, where the document's V1 text is read back as a float64 - as every V1
decode and Yjs's `JSON.parse` read it, so only a document fed V2 or written
locally holds one, and none can whose writers send no embed and no format
value other than a string, a boolean or null. The report counts each value
at its longer form from the apply that brings it, so a total that starts from
a room holding neither class is never below the state in either form: it
runs 4 bytes a wide integer above a merged state and a byte a rounding
integer above a direct one, at most 588 bytes above across 2,400 applies of
parks, fills, overwrites, embeds and deletes. A base encode of a room that
already holds such values is short of the total's form by 4 bytes a wide
integer if taken while anything is pending, and by a byte a rounding integer
if taken while nothing is; a room loaded through V1 holds no rounding
integer, so its base taken while nothing is pending is exact.

Where the report cannot know a part of the state it takes the most that part
can add, never less:

- a delete range added to a client holding more than 254 structs counts one
  byte over where the varuint counting that client's ranges does not grow, as
  at the 1,001st range, which reports 14 against 13;
- a struct appended, split or merged at clocks a parked struct also holds, as
  where an update re-sends what the room holds parked, counts 2 × (the varuint
  of its client + the varuint of its clock) over, and the parked copy until it
  leaves the queue: across 12,000 applies of re-sent states the worst apply
  was 730 bytes over its growth;
- a client's section where what the queue holds of it is not known exactly,
  after a refused apply or a drain that dropped a struct, counts the skip,
  start clock and section header a park can add.

A park's merge into the queue can drop a parked struct for the copy an update
re-sends. The report reads what the queue holds before that merge; read after
it, the copy was counted against a gap the state never had, 2 bytes over on
10 of 6,000 applies of updates that arrive late and below the state on 129 of
12,000 applies of re-sent states.

The report covers its own apply's transaction alone. On a document whose text
root has been read with `GetText` (a raw root never runs it), a remote apply
that leaves format markers redundant is followed by the format cleanup, a
local transaction that commits after the report and emits its own update.
Measured with GC off: A deletes "abc" while B bolds its last character, and
the apply that brings A's delete to a room holding B's format reports 9 while
the state grows by 18, the cleanup's delete of the redundant marker adding a
delete-set entry of 9 bytes for B's client of 2^40 + 1. With GC on the same
case reports 6 and the state grows by 6. An owner bounding state counts those
commits too.

## v1.55.1-sami.10

This fork release retains the complete
[v1.55.1-sami.9 release](https://github.com/sjawhar/ygo/releases/tag/v1.55.1-sami.9)
and adds two opt-in features. There are no wire format changes, and a document
that sets no report callback and a server that sets no write timeout behave
exactly as before.

### A report of what each apply leaves the document holding

`crdt.WithApplyReport` and `Doc.SetApplyReport` register a callback that fires
as each remote apply commits — under the document lock, inside the apply's own
transaction. It lets an owner that admits or bounds remote updates track a
room's size from what the apply actually left, rather than keep a pre-apply
estimate of its own.

The report carries `Structs`, the document's structs with parked ones
included, as a running total; and `Integrated`, `Bytes`, `Split` and `Decoded`
as the apply's own deltas, which are the four counts `ApplyBudget` bounds. A
refused apply reports nothing: the document is unchanged, and its tally is in
the `RefusedUpdateError` instead. The total is two counters, not a whole-state
encode, because the encode does not scale: on a 494,309-struct room the total
is about 13 microseconds against 53 milliseconds to encode the state.

The callback runs behind the commit, so a panic in it reaches the caller
without skipping the commit's own cleanup, exactly as a panic in an observer
does. It must not read the document from inside the callback — it holds the
write lock, so a read would deadlock.

### A configurable peer write deadline

`Server.PeerWriteTimeout` sets the deadline on one WebSocket write to a peer,
in the shape of the existing `PeerWriteQueueBytes`. Left unset it keeps the
existing 10-second default, so no deployment's behaviour changes. An embedder
that enforces its own slow-peer bound can set a shorter deadline, so a reader
draining a backlog that is within that bound is not dropped by the package
constant before the embedder's own policy can act.

## v1.55.1-sami.9

This fork release retains the complete
[v1.55.1-sami.8 release](https://github.com/sjawhar/ygo/releases/tag/v1.55.1-sami.8)
and corrects one over-charge it introduced. There are no wire format changes,
and a document that sets no budget is unchanged.

### The defect

v1.55.1-sami.8 made `ApplyBudget.Bytes` count a deleted range its full claimed
clock span. A deleted run carries no content — what the document keeps for it
is a range record of two integers, whatever span it names — so charging the
span counted memory that does not exist. A fifteen-byte frame claiming 2^40
clocks of a client the document had never seen, which deletes nothing, was
refused as if it carried a terabyte of content. A reconnecting client sends
exactly such a frame in its whole-state handoff, so the over-charge refused
legitimate sync, in the same shape v1.55.1-sami.6 was cut to stop.

### The fix

`Bytes` no longer counts a deleted range's span, in either place sami.8
charged it: an integrated `ContentDeleted` tombstone, and a parked
garbage-collected range a merge grows. A delete is bounded as it was before
sami.8 — by the number of ranges it carries (`Decoded`), the splits its edges
make (`Split`), and the tombstone structs it integrates (`Structs`). Only the
span goes uncharged, because it was never a cost. Measured: admitting a 2^40
-clock tombstone allocates about 48 objects, and growing a parked range by
2^30 clocks about 32 — both independent of the span — while a flood of ten
thousand distinct delete ranges is still refused by `Decoded`.

A `Bytes` budget that refused such a delete at v1.55.1-sami.8 admits it here.
Nothing a delete was bounded by is loosened.

## v1.55.1-sami.8

This fork release retains the complete
[v1.55.1-sami.7 release](https://github.com/sjawhar/ygo/releases/tag/v1.55.1-sami.7)
and closes ten ways a remote update could get past the apply budget, the
allowed-roots rule, or a refusal, that a release review found against Dispatch
at v1.55.1-sami.7. There are no wire format changes, the series
`SplitUpdateV1` produces is unchanged, and a document that sets no budget, no
allowed-roots list, no refused-content set and no scan bound behaves exactly
as before.

### What a refusal must never do, and now does not

The worst of the ten: a refused update could change the document. A delete
whose range fell inside a supplementary character's UTF-16 surrogate pair
split the character, and if the apply was then refused, re-joining the halves
did not restore it — the character became two replacement characters, no
observer fired, and re-syncing the full state could not repair it because the
clocks were already present. The split counter now refuses before the split is
made, so a refused update leaves the document byte-for-byte as it was.

### What the budget now bounds that it did not

- **Splits a delete makes.** `ApplyBudget.Split` bounds the structs an apply
  adds by cutting items the document already held; a one-character delete can
  no longer get past a budget that allows no new structs. `Split` follows the
  other fields: below zero is no limit, zero allows nothing. A split made
  while draining the pending queue is charged to `Split` too, but a drain that
  passes it refuses the drain alone and parks the backlog again whole — the
  update that filled the gap still lands, because the content whose splits
  passed the budget is another sender's and the filler can do nothing about
  it. A caller that wants the hard failure makes it from its own room state.
- **Parked content.** A struct that waits on a missing clock is counted when
  it parks, so an update can no longer park unbounded content under a zero
  budget and have a later tiny update land it all.
- **A map key, a nested type name, and a retained root name** are counted in
  `Bytes`; an in-place extension of a parked, garbage-collected range is
  charged its new length.

### What a sender may no longer reach

- **A root it was never allowed.** The allowed-roots rule is now applied when
  a write parks, not only when it drains, so a sender restricted to one root
  can no longer write into another by referencing a container that has not
  arrived yet and waiting for a trusted peer to create it. A parked write
  carries the roots of the apply that parked it.
- **A refused content kind.** `WithRefusedContent` names content kinds a
  remote apply may not carry, checked even when the kind is nested inside
  another type.

### New for a caller that weighs a sync

`Server.OnStateAnswer` (package `provider/websocket`) runs before
`EncodeSyncStep2Split` answers a client's first sync, so a caller can weigh or
refuse an answer whose encode would otherwise be unbounded. Its reported
struct count includes the pending queue the answer also carries, and a hook
that waits reads `StructsNow()` for the room as it stands when it admits the
answer rather than when it was first called.

## v1.55.1-sami.7

This fork release retains the complete
[v1.55.1-sami.6 release](https://github.com/sjawhar/ygo/releases/tag/v1.55.1-sami.6)
and corrects a denial of service that v1.55.1-sami.3 introduced. There are no
wire format changes, and the series `SplitUpdateV1` produces is unchanged.

### The defect

`crdt.SplitUpdateV1` cuts a room's state into bounded frames, and
`sync.EncodeSyncStep2Split` calls it on every browser's first sync. Its walk
visited clients in the order the encoder writes them, descending, and repeated
whole passes until a pass placed nothing. When a document's structs chain
across clients — the item of client N+1 naming the item of client N as its
left origin, which is what a room looks like when people append in turn — the
dependencies run the other way, so each pass placed about one struct and the
walk made a pass for every client. The work grew with the square of the
clients: 1,000 chained clients took 56 ms, 4,000 took 1.0 s, and 40,000 took
about 100 seconds of processor time for a single handover.

A browser syncing such a room was sent nothing for the whole of that wait —
no second sync step, no update, no close and no error — so the document could
not be opened live by anyone, and every later load paid the same cost. A
client can build that chain deliberately.

### The fix

The walk keeps a heap of the waiters on each dependency and, when a placement
frees a waiter, queues it in the pass the old walk would have reached it in.
It therefore does the work once rather than once per client. The same 40,000
chained clients now take about 0.29 seconds, most of it decoding and encoding
rather than walking.

Because a freed waiter is queued exactly where the old walk would have placed
it, the placement order is the same and so are the bytes. `SplitUpdateV1`
keeps its signature and every documented property: each update but the last
integrates on its own, the last carries the parked structs and the deletions
no struct delivers and is always present, and `maxBytes` holds but for the two
exceptions its documentation names.

### How the output was checked

The author replayed 441 inputs — every shape the existing suite covers, plus a
seeded random corpus across five frame sizes and partial receiver state
vectors — through both builds and compared the length and digest of every
update of every series. This release was then checked independently with a
second corpus of 85 splits producing 1,013 parts, compared byte for byte
between the two builds, and the scaling was measured through the public API
alone: 1,000 chained clients 40.3 ms before against 1.9 ms after, 2,000
75.5 ms against 5.1 ms.

## v1.55.1-sami.6

This fork release retains the complete
[v1.55.1-sami.5 release](https://github.com/sjawhar/ygo/releases/tag/v1.55.1-sami.5)
and corrects one defect in it that a client can see. There are no wire format
changes.

### The defect

A document with an allowed-roots list refused an update that named a root the
document already held, even when the update wrote nothing under it. A browser
that reconnects hands the server the whole state of its document, and that
update names every root the document holds, because the decode resolves a
struct's root while reading it — before it discovers the document already
holds that struct and skips it. So a handoff that integrates nothing was
refused, and the document stopped syncing for that person.

### The fix

The name check in the decode now refuses only a root the document does not
already hold. A root it does hold is judged by the containment rule alone.
That division is the right one: the name check's job is "a sender may not
create a root the owner did not allow", and containment's is "a sender may
not add to or delete under one". Together they refuse every forged write and
stop refusing a handoff that writes nothing. A new item under a held but
disallowed root, and a delete under one, are still refused.

### Also

`crdt.ErrPendingCap` is why a document refuses an update that would park more
than `WithMaxPendingItems` allows. It wraps `ErrInvalidUpdate`, so
`errors.Is(err, ErrInvalidUpdate)` still holds and no existing caller changes.
It exists because that refusal and bytes that do not read want opposite
answers from a server: a sender of unreadable bytes is broken and may be
dropped for good, while the pending cap is transient and the sender should
stay connected until its gap fills.

## v1.55.1-sami.5

This fork release retains the complete
[v1.55.1-sami.3 release](https://github.com/sjawhar/ygo/releases/tag/v1.55.1-sami.3)
and lets a document bound what each remote update may cost it. There are no
wire format changes, and a document that sets neither a budget nor a list of
allowed roots behaves exactly as before.

### Why

A document applied whatever a peer sent it. One frame could declare two
million values, and the apply allocated every one of them before anything
looked at how large the update was, so a single remote update could take the
memory of the process that applied it.

### What a document can now bound

`crdt.WithApplyBudget` and `Doc.SetApplyBudget` give a document a budget it
asks for, under its lock, as each remote apply begins, with that apply's
origin — the same shape as the existing `WithIntegrateScanBudget`. An
`ApplyBudget` bounds three costs: `Decoded`, the values the apply may decode;
`Structs`, the items it may integrate; and `Bytes`, the content bytes it may
add. A field below zero is no limit and zero allows nothing, so `Structs: 0`
means "this update may integrate no item of its own" while still admitting a
delete. The values are counted off the frame's own bytes before the decode
allocates for a declared length, which is what makes `Decoded` bound the
apply's memory rather than report it afterwards.

`crdt.WithAllowedRoots` and `Doc.SetAllowedRoots` name the roots an apply may
touch. It is a containment rule over everything the update adds or deletes,
not only over the root names the wire carries, because an item written beside
content the document already holds inherits its parent and names no root.

A refused update leaves the document as it was: no observer fires, and
`ApplyUpdate` returns a `RefusedUpdateError` reporting what the apply decoded,
integrated and added, and which root or split refused it.
`crdt.ParseUpdateMeta` and `ParseUpdateMetaV2` read an update's shape without
applying it, and `Doc.StructCount` is the count an owner sizes a budget
against.

### Measured

On the machine that cut this release: a frame declaring two million values is
refused under `Decoded: 1` having allocated 2,016 bytes, where counting the
values the decode had built allocated 32,008,272 of them first. An update of
32,768 nested types takes 51 ms under a roots list against 45 ms with none.

### A note on v1.55.1-sami.4

The tag `v1.55.1-sami.4` carries this same tree and resolves as a module, but
it has no published release: it was cut before this file carried a section for
it, and the release workflow refused to publish. The tag was left where it is
rather than moved, because the Go checksum database had already recorded that
version and moving it would make every verifying consumer fail. Pin
`v1.55.1-sami.5`.

## v1.55.1-sami.3

This fork release retains the complete
[v1.55.1-sami.2 release](https://github.com/sjawhar/ygo/releases/tag/v1.55.1-sami.2)
and changes how the websocket provider answers a peer's SyncStep1. It also
makes the Redis awareness replay test deterministic. There are no wire format
changes or additional breaking changes beyond those declared in v1.55.1-sami.2.

### Why

A client joining a large room was sent the room's whole state as one
SyncStep2. A browser applies one Yjs update in one main-thread task, so a
1.22 MB state was a single task of half a second to three and a half seconds —
long enough to miss any frame budget, and nothing the client could break up.

### What the server now sends

The answer to a SyncStep1 is the same state in Update messages (type 2)
targeting frames of at most 64 KiB, and then one SyncStep2 (type 1), last.
Each Update integrates on its own — once a client has applied one it holds every struct
that frame carried and waits for none — so the receiver does one short task
per frame. A split by byte length would not do this: a struct cut in half, or
one that arrives before the struct it names, parks until a later frame. The
cut is made over the structs of the update, so each frame is a dependency-
closed set of them, and a text item longer than a frame is cut at a character
boundary.

Content occupying a single clock cannot be cut and is carried whole even
when it exceeds the cap. The final SyncStep2 can also exceed the cap when
the server holds parked structs; these exceptions are documented on
`crdt.SplitUpdateV1`.

Deletions ride in the frame that carries the structs they name, so a client
never renders content a later frame deletes. The final SyncStep2 carries only
what no Update could: the deletions of clocks no frame delivered, and the
structs the server itself holds parked.

The frames of one answer are queued together, in order, while the server
handles the SyncStep1 and before it reads the client's next message. Nothing
queued after them can overtake them, so a client that marks a document synced
at its first SyncStep2 — `@hocuspocus/provider` does — sees it only once every
Update is in, and no SyncStatus for a frame it sent next arrives first. A
1.22 MB state is 20 frames, well inside the 512-frame default write queue
(`Server.PeerWriteQueueSize`), and the answer is charged to
`Server.PeerWriteQueueBytes` on the one decision the single frame it replaces
got, so a peer that fit before still fits.

The connect handshake is unchanged and still carries no state: a peer that
sends no SyncStep1 is sent none. The slow-peer resync under `SlowPeerResync`
is unchanged and still sends one full-state SyncStep2.

### New API

- `crdt.SplitUpdateV1(update, sv, maxBytes)` is the cut itself, over a V1
  update, for a caller with its own transport.
- `sync.EncodeSyncStep2Split(doc, step1msg, maxBytes)` is the answer, as sync
  messages.

Both are additions; `sync.EncodeSyncStep2` is unchanged.

### Cost

Each join adds one full update decode and encode. The measured 1.22 MB
document uses about 0.02% more bytes on the wire. The default write queue
remains 512 frames.

### Redis awareness test

The Redis stream-reader test fixes one awareness read's cursor to the
existing tail after sync replay reaches the sink, then holds that read
until the live witness is published. Both positive delivery witnesses and
the stale-presence rejection remain. This changes only the test: production
Redis commands and awareness replay policy are unchanged.

## v1.55.1-sami.2

This fork release retains the complete
[v1.55.1-sami.1 release](https://github.com/sjawhar/ygo/releases/tag/v1.55.1-sami.1)
on upstream main 510c2cf5 and advances three members: the pending-update
fixes in reearth/ygo#340, the websocket lifecycle fixes in reearth/ygo#342,
and the room-load cancellation capability in reearth/ygo#375. The other
members, `Doc.Clone`, per-apply scan budgets and all integration repairs
remain included. No wire format changes.

### What callers must change

**Logical content lengths and offsets are `uint64`, including on 32-bit
builds.** `Content.Len()` returns `uint64`; `Content.Splice(offset)` takes
`uint64`. Custom implementations must change both signatures.
`NewContentDeleted`, `NewContentMove` and `ContentMove.TargetLen` also use
`uint64`. Check bounds before converting a length to `int` for a string or
slice. Rendered text and array positions remain `int`. This removes the
32-bit overflow of coalesced deleted and garbage-collected spans without
removing the existing string, list, allocation or struct-count limits.

The client-ID rotation, no-op observer and update-log contracts from
v1.55.1-sami.1 remain unchanged. A caller that tracks its own client ID must
still read `ClientID()` after re-applying its own updates. Logged `Update`
and `Parked` bytes must both be replayed; a parked-only log entry need not
have a matching `OnUpdate` call. Bounded applies still roll back completely
on failure; unbounded applies may retain and relay a partial commit.

### Cancellation and websocket lifecycle

- `Server.CloseRoomContext(ctx, name, force)` cancels an existing room's
  load wait without closing the room. `CloseRoom` keeps its signature and
  uses a background context.
- `Server.CloseRoomWithinContext(ctx, name, doc, force)` provides the same
  cancellation for a close called inside its own `Apply` callback.
  `CloseRoomWithin` keeps its signature and background-context behavior.
  Both context methods preserve room identity and in-use checks. Once
  close starts, peer disconnection and persistence draining finish.
- `Server.Apply` honors cancellation while it waits for an existing room
  to load. A cancelled waiter releases only its own in-flight reference;
  it does not invoke its callback or cancel the shared load. Another
  waiter can use that room. Cancellation does not interrupt the caller
  that loads a new room from persistence, or a callback already started;
  committed transactions still finish persistence and broadcast.
- A failed join reclaims an existing empty room in eager eviction mode
  (`RoomIdleTimeout <= 0`) when its last peer left during the join.
  Idle-resident and in-use rooms remain resident. A rejected join does
  not force an active room's persistence flush.

### Pending updates and retained composition

The retry decision checks only clients whose clocks advanced, rather than
scanning all clients a parked queue waits on. `Doc.Clone` copies an earlier
wake and bounded-apply rollback restores it with the client clocks, so a
later empty update can still drain a queue woken before the failed apply.
The scan-budget take-back continues to restore queue slots, deleted ranges
and the park record's drained list.
Cache rebuilds skip emptied queue slots, so a clone accepts the same parked
update resends as its source, including after an overlapping replacement.
Default document UUIDs retain their v4 format and random bytes while direct
hexadecimal encoding removes formatter-pool allocation variability.

Deleted-content compatibility tests cover rooted items, both origins,
garbage collection, snapshots and wide spans against Yjs. They protect the
existing fix that marks deleted content deleted during integration; this
test addition introduces no further runtime behavior change.

The malformed-V2 relay corpus asserts convergence at both the case's cap
and the `1<<20` control cap. Clone tests and benchmarks, the subdocument-copy
refactor, `ChangedTypes`/`Parent` garbage-collection repair, scan-budget
panic handling and post-garbage-collection update-log encoding remain
included. Upstream pull requests #331, #332, #333, #335, #336, #338, #347,
#350, #351, #359 and #369 keep the same release parents.

## v1.55.0

**Who is affected: servers that bridge many awareness clients over a single
websocket connection.** Everyone else sees no change.

`Server.MaxAwarenessClientsPerConn` is new and on by default. A client can claim
any awareness client ID, so one connection could fill a room's presence budget
and, with a relay attached, have the fabricated IDs fanned to every node that
holds the room. Each entry of a frame is now judged as the room applies it: an
entry that would take a connection past the cap is refused, logged at debug,
and reaches neither the room, its other peers nor the relay, while the rest of
the frame applies.

`0`, the default, selects 64. A negative value disables the gate and restores
the previous behaviour, and a positive value is used as given. This inverts the
`0 = unlimited` convention of `MaxAwarenessBytesPerRoom` and
`MaxAwarenessClientsPerRoom`.

The cap is not a limit on room size. Only client IDs the connection introduced
that are still live count against it. A browser tab introduces one. The
timeout-removal broadcasts y-protocols clients send, which name other clients'
IDs as nulls, and the full-state echoes they send, which re-assert IDs the room
already holds, cost nothing.

Because a removal frees the slot, the cap bounds concurrent presence rather
than how many IDs a connection creates over its lifetime: each ID a connection
introduces and retires leaves a tombstone. `MaxAwarenessClientsPerRoom` bounds
tombstones, and `AwarenessExpiry` reclaims them; neither is on by default, so
set both if untrusted peers can reach the server.

An embedder that fans many users through one connection introduces as many IDs
as it carries, so it must raise the cap or disable it. The setting is
server-wide: a trusted bridge beside untrusted browsers raises it for all of
them.

With the gate on, peers can no longer claim client ID `0`, the room's own
awareness client: no removal from the wire could retire it, so it stayed until
the room was evicted. Disconnect behaviour also narrows. A connection's
departure removes the awareness IDs it introduced and has not itself removed,
where before it removed every ID the connection had ever named in a frame.
Presence a connection only updated — an ID another connection or the relay
introduced — stays with whoever introduced it until that owner leaves,
`AwarenessExpiry` sweeps it, or the room is evicted. Set `AwarenessExpiry` if your clients take
over each other's IDs. Disabling the gate with a negative value keeps the old
tracking ceiling, but tracks only IDs named by entries the room applied.

**Who is affected: servers that set `MaxAwarenessClientsPerRoom`.**

Removal tombstones count toward the cap, so churn could fill a room with them
and lock new clients out until `AwarenessExpiry` reclaimed them, or for good
without it. Now a new client asserting presence at the cap reclaims the oldest
tombstone instead. An unseen client's removal is still refused at the cap, and
so is a newcomer when every entry is live. The reclaimed tombstone's clock is
forgotten early, the same trade-off `PurgeTombstones` makes after its grace
period, though here it can happen without `AwarenessExpiry`: a delayed stale
update for that client is then accepted as new.

**Who is affected: clustered servers that want to keep relayed presence from
crowding out local clients.** Opt-in; nothing changes unless you set it.

`Server.MaxForeignAwarenessClients` refuses presence relayed from another node,
for a client ID that is not currently live (new, or removed and returning), once
the room holds this many live awareness entries. A client that is live keeps
updating. `0`, the default, disables it, and a value at or above a bounded
`MaxAwarenessClientsPerRoom` has no effect.

Sizing needs care, because a number that looks safe shuts out most of a room:

- Set it as a large fraction of `MaxAwarenessClientsPerRoom`. Reserving
  roughly 1/8 of the cap for local clients is a reasonable starting point.
- In an N-node cluster, relayed presence is legitimately about (N-1)/N of a
  room's users, so the reservation you want is the small side. A sub-cap sized
  like a minority quota shuts out most of the room.
- `Inject` creates a room with no local peers when it is not resident, and all
  presence in it is relayed. There the sub-cap is that node's entire presence
  ceiling for the room. Without it the ceiling is `MaxAwarenessClientsPerRoom`,
  or none when that is unset.
- The threshold counts all live entries, local and relayed, so once local
  clients fill the room, relayed presence is shut out sooner than a true
  per-origin quota would shut it out.

A refused entry is skipped without an error, so the relay does not see a routine
refusal as a delivery failure.

Local peers now receive an awareness frame as sent only when the room applied
it exactly; otherwise they get the room's state for the clients it applied, so
presence the room refused, discarded as stale or dropped as invalid no longer
reaches them. It also stops the server re-broadcasting the equal-clock echoes
y-websocket clients send of every awareness update they apply, so an update
costs about N frames in a room of N clients rather than N².

New exported API in `awareness`: `Awareness.ApplyUpdateWith` with
`ApplyOptions`, `AdmitEntry` and `ApplyResult`, which the server uses for both
caps, and `Awareness.SetMaxForeignClients`. `docs/CLUSTERING.md` covers both
settings.

**`YText.WalkFormatting` exposes live formatting boundaries.** Concurrent
formatting and deletion can leave formatting markers without visible text.
`ToDelta` describes visible text, so those markers are absent from its output.
Applications that validate formatting keys and values or account for live CRDT
items can inspect them through the new callback. `YXmlText` inherits the method.

The walk holds the document read lock. Call it outside transactions, and do not
mutate values or call document APIs from the callback. Returning an error stops
the walk and returns that error unchanged. The helper does not modify the
document or change merging, encoding, or existing readers.

Closes #317.

**Accessing a root as a different type now panics instead of discarding it.**
The first accessor fixes a named root's type for the document's lifetime.
`GetText("x")` after `GetMap("x")` used to replace the map and lose its
contents; it now panics with an error wrapping the new `crdt.ErrRootTypeMismatch`
and leaves the map unchanged. A root that has only arrived in a peer's update
has no type yet, so the first local accessor still decides it, as in Yjs. Code
that relied on the silent replacement now panics. The mobile bindings recover
the panic: methods with an error return return one wrapping
`crdt.ErrRootTypeMismatch`, and `GetText` returns `""`, so a mismatch cannot
crash the iOS or Android host app. Closes #293.

## v1.54.0

**Who is affected: anyone who applies updates from peers they do not fully
trust, which includes every `provider/websocket` server.**

A V1 update whose delete set contains a range of length 0 deleted the whole
item at that clock. Any connected peer could send a 6-byte update that wiped
text or array content another client wrote, and Yjs peers, which delete
nothing for such a range, diverged from ygo. Zero-length ranges are now
ignored, matching Yjs. Converting such an update to V2 with `UpdateV1ToV2`
also produced an update that failed to decode; the V2 encoder now drops these
ranges, since they delete nothing. No API or wire format changes.

**Who is affected: servers that set `HocuspocusFraming` for
`@hocuspocus/provider` clients.** Connections on plain y-websocket framing get
no `SyncStatus`. On either framing, a partly applied update now reaches the
room's other peers (below).

`@hocuspocus/provider` counts the edits it has sent and lowers the count only
when the server answers one with a `SyncStatus` (tag 8) message, which
`@hocuspocus/server` sends after every SyncStep2 or Update. ygo defined the tag
but never sent it, so against ygo the provider's `hasUnsyncedChanges` stayed
true for as long as the connection lived, and an editor could never tell its
edits had reached the server.

With `HocuspocusFraming` set, ygo now answers every SyncStep2 or Update, under
Sync (tag 0) or SyncReply (tag 4), with exactly one `SyncStatus`, in the order
the frames arrived, so a client can pair each answer with the frame it sent:

| The client sends | The room | `SyncStatus` |
|---|---|---|
| a SyncStep2 or Update | applies it | 1 |
| a SyncStep2 or Update | does not fully apply it (it overflows `MaxPendingItems`, say) | 0 |
| an Update, read-only | does not take it | 0 |
| a SyncStep2, read-only | already holds everything in it | 1 |
| a SyncStep2, read-only | lacks something in it, and does not take it | 0 |
| a sync frame that does not decode | closes the connection with 1002 | none |

Three answers differ from `@hocuspocus/server` 2.15.3, on purpose:

- **An update the room does not fully apply.** `@hocuspocus/server` answers 1
  there: Yjs has no cap on pending structs, so it parks an update that
  overflows `MaxPendingItems`, and y-protocols swallows any error from an
  update that does not decode. An answer of 1 tells the client the room holds
  an edit it does not. ygo answers 0 and keeps the connection, so the client
  keeps the edit. An unrelated update on the same connection is answered 1.
  The client's own next edits come after the part the room never took, so
  the room parks them waiting for it: each is answered 1 while it fits under
  the cap, as any update that parks is, and 0 once the cap is full. The room
  shows none of them until the part it lacks arrives.
- **A sync message that does not decode** (its sub-type is unknown or
  missing, or its payload is cut short). On a read-write connection,
  `@hocuspocus/server` answers a SyncStep2 or Update whose payload is cut short
  with 1 and keeps the connection, because y-protocols' `readSyncStep2` catches
  the read error along with the apply error. Other such messages get 0 (a
  read-only Update) or a 4403 close (an unknown or missing sub-type, a SyncStep1,
  a read-only SyncStep2). ygo sends no `SyncStatus` for any of them and closes
  with 1002 (protocol error): an answer of 1 would acknowledge an edit the room
  never saw, and 4403 would strand the provider. From the moment ygo queues
  that close, it handles no later frame from the connection, including frames
  already received.
- **A read-only SyncStep2 whose update does not decode.** `@hocuspocus/server`
  closes the connection with 4403, because its `snapshotContainsUpdate` check
  throws. ygo answers 0 and keeps the connection: the room does not hold the
  update, and 4403 would strand the provider.

`crdt.SnapshotContainsUpdateV1` is new: it reports whether a snapshot already
holds everything a V1 update carries, as Yjs `snapshotContainsUpdate` does.
`crdt.DocContainsUpdateV1` is new too: the same check against a live document,
which decodes the update first, takes only the document's read lock, and
checks the update's deletion ranges against the store in one forward pass per
client. The read-only SyncStep2 answer uses it, so the answer to a viewer's
SyncStep2 no longer takes the room's exclusive lock.

**The part of a partly applied update now reaches the other peers.** ygo
integrates an update item by item, so one that overflows `MaxPendingItems` can
leave part of itself in the room. The server used to broadcast nothing for
such an update; it now broadcasts exactly the part that integrated, on either
framing. `crdt.ApplyUpdateV1Landed` is new: it applies an update as
`ApplyUpdateV1` does and, when the apply fails, returns that part as a V1
update.

**Closing a connection now stops its input.** Once the server queues a close
for a connection (the 1002 above, or 4401 after a failed in-band auth), the
read loop handles nothing more from it, as it already did after a
context-cause close.

**Who is affected: servers that want to look at a read-write peer's update
before it applies** — a per-document size bound, schema validation, write
moderation — or that want a lock of their own held across the apply.

`Server.OnPeerUpdate`, if set, runs in place of the room's own apply of a
read-write peer's SyncStep2 or Update (Sync/SyncReply, tags 0/4). It is handed
the room name, its document, the update's V1 bytes and the transaction origin,
and an `apply` function that applies the update exactly as the room does
without a hook. A second call to `apply` returns `ErrPeerUpdateApplied`.
`apply` must be called before the hook returns: a call after that applies
nothing and returns `ErrPeerUpdateHookReturned`, since by then the peer has
been answered and the update would reach no other peer.

An update the hook refuses (it returns, or panics, without `apply` having
applied it) is not broadcast, is answered `SyncStatus(0)` on a
Hocuspocus-framed connection, and closes the peer after that answer:

| The hook | Close |
|---|---|
| returns or wraps a `*PeerClose{Code, Reason}`, Code 1000 or 3000-4999 | Code and Reason, the reason cut to 123 bytes at a rune boundary |
| returns a `*PeerClose` with any other code | 4205 "Reset Connection" |
| returns any other error, or panics | 4205 "Reset Connection" |

The close is needed because the client's later edits build on the refused
one, so the room could not integrate them: without it they would park in the
room, be answered `SyncStatus(1)` and reach the other peers, who would park
them too. The client still holds the refused edit, so when it reconnects it
sends it again, with any edit built on it, and the hook sees each of them
again; an edit the hook applies that builds on a refused one parks in the
room. `@hocuspocus/provider` 2.x reconnects at once after a 4205 close, so a
hook that keeps refusing a 2.x client keeps closing it; a `*PeerClose` with
4401 stops it reconnecting. 4.x waits its configured `delay` first. Plain
y-websocket connections are closed the same way.

When the hook calls `apply` and the room itself does not take the update (it
overflows `MaxPendingItems`, say), the peer is answered as without a hook and
keeps the connection, unless the hook returns a `*PeerClose`. An update
`apply` applied is broadcast and answered `SyncStatus(1)` whatever the hook
returns afterward. Read-only peers never reach the hook, as before. Nil, the
default, leaves every peer's update applied exactly as it was.

This is the counterpart of `@hocuspocus/server`'s `beforeHandleMessage`
(`packages/server/src/Connection.ts`), which runs before the message
handler's own apply and closes the connection on a rejection with the error's
code and reason, or with `ResetConnection` (4205) when it has none.

## v1.53.1

**Who is affected: servers that set `RoomIdleTimeout` and write to rooms with
`Apply`, or run a cluster relay.** With `RoomIdleTimeout` at zero (the
default), nothing changes.

With `RoomIdleTimeout` set, the background sweeper evicts an empty room once it
has been idle that long, but it only considers rooms carrying an idle stamp,
and only the last peer leaving set one. `Apply` and the relay's `Inject` clear
the stamp while they run and never set it again. So a room that only `Apply`
wrote to, or that a relay delivery created on a node where no peer had joined
it, stayed in memory until the process exited, and `MaxResidentRooms` did not
count it. Worse, a single `Apply` on a room whose last peer had already left
wiped that room's stamp, so a server that answers reads or writes through
`Apply` kept every room it ever touched.

`Apply` and `Inject` now stamp the room idle when they return — on success, on
`ErrNoChanges`, on any other error and when `fn` panics — if no peer is
connected. The sweeper then evicts the room `RoomIdleTimeout` after the last
call, flushing it durably first as it does for any idle room, and
`MaxResidentRooms` counts it. A room is never evicted while a call on it is
still running, and a peer that joins clears the stamp as before. No API or
wire format changes. Without a persistence adapter an evicted room's state is
discarded, so a server that keeps state in memory through `Apply` alone should
configure persistence or leave `RoomIdleTimeout` at zero.

## v1.53.0

**Who is affected:** anyone building the iOS or Android bindings with
`gomobile bind`. Server and library users see no change.

**The Android bindings build again.** Following the README's
`gomobile bind -target=android` failed twice over: current `gomobile` refuses
to run unless `golang.org/x/mobile` is in the module's dependencies, and once
that was added, the generated JNI code did not compile because
`SyncClient.SetOnStatus`'s parameter name clashed with a name gobind uses
internally. The parameter is renamed, which changes nothing for callers.

**`mobile/` is now a separate Go module.** `golang.org/x/mobile` requires
Go 1.26, and putting it in the root module would have forced every user of
ygo onto Go 1.26. Instead `mobile/` has its own `go.mod`, which pins the
`gomobile` and `gobind` tools and builds against your checkout. The build
commands now run from inside `mobile/`:

```sh
cd mobile
go install tool
gomobile bind -target=ios .
gomobile bind -target=android -androidapi 21 .
```

The root module still requires only Go 1.23, with the same dependencies.

**This is a minor release because a package moved.** The root module no longer
contains `github.com/reearth/ygo/mobile`. Go code that imported it directly,
rather than binding it, must now require the new module, which needs Go 1.26:

```sh
go get github.com/reearth/ygo/mobile@v1.53.0
```

CI now runs a real Android bind on every pull request, so this cannot
silently break again. Closes #315.

## v1.52.0

**Who is affected: nobody, unless you choose to be.** If your server never
cancels a request context with a cause of its own, nothing changes.

**What is new.** A server that embeds `provider/websocket` can now end a single
peer's session with an application close code. Cancel that peer's request
context with `context.WithCancelCause`, passing a cause that implements
`CloseCode() (int, string)`. The peer then receives a close frame with that code
and reason instead of the connection simply dropping.

This is for cases where the client needs to know *why* it was disconnected —
for example, a user whose access was revoked while their document was open.
Without a close code, the client sees an abnormal closure (1006), which looks
like a network failure, so it reconnects. With one (say 4001, "session
revoked"), the client can stop and tell the user what happened.

The cause may be wrapped, as in `fmt.Errorf("revoking %s: %w", user, cause)`.
Only codes 1000 and 3000–4999 are sent, since a client rejects the others as a
protocol error. The reason is truncated to 123 bytes, the most a close frame can
carry, and invalid UTF-8 is dropped from it. From the cancel on, the server
ignores everything the peer sends, so a revoked client cannot keep editing by
not reading its socket; the close frame waits at most one second.

**What stays the same.** A context cancelled with any other cause, with no
cause, or with a code that cannot be sent closes the socket exactly as before,
with no close frame. No exported API was added. Closes #264.

## v1.51.13

**Who is affected:** servers that apply updates from peers they do not trust,
and code that deletes nested shared types or reads documents with `ToJSON`,
`ToSlice`, `Entries` or `ToXML`.

**A very deep document can no longer crash the process.** Deleting a nested
shared type, or reading a document as JSON or XML, used one goroutine stack
frame per nesting level. A peer could build a document millions of levels deep
through many small updates, and deleting or reading it then ended the whole
process, every room on a server included, with a fatal stack overflow that
`recover` cannot catch. Building such a document takes tens of megabytes of
updates and gigabytes of heap at Go's default stack limit. These operations no
longer grow the goroutine stack with depth, and give the same results in the
same order.

**`ToJSON` is faster and holds the document lock for less time.**
`YArray.ToJSON` and `YMap.ToJSON` write JSON directly instead of building
intermediate slices and maps. They copy values out under the read lock and
format them after releasing it, so concurrent writers wait less than before:
52–76% less lock time on 10,000-element containers. Output bytes are
unchanged.

**Upgrading.** No API change. Thanks to @sjawhar for the fix.

## v1.51.12

**Overlapping updates no longer duplicate content.** When out-of-order V1/V2
updates partially overlap a pending text or array range, the retry now skips
its already received prefix and inserts only the new suffix. This also applies
to orphaned ranges after container garbage collection, preserving correct clocks
across checkpoint restore so later updates are not silently skipped.

**Large dependency queues restore faster.** The V1/V2 within-update resolver
processes producers before their dependents and completes contiguous client tails
before returning to consumers. This accelerates reverse client chains, including
updates with multiple structs per client, without leaving ready tails for costly
later insertion. The same range index tracks prefix coverage, preventing shorter
overlapping copies from hiding a producer and forcing repeated retries.

Small queues and queues making no progress avoid the dependency index. Complex
queues use temporary memory proportional to their size; remaining unresolved
items retain the fixed-point fallback and the configured persistent pending limit.
The public API and update encodings remain compatible.

**Documents several people typed into load, merge and catch up in
milliseconds.** When peers take turns editing one text, each peer's structs
depend on the others', and loading the document, merging its updates or
receiving them out of order used to take seconds once it grew to tens of
thousands of edits. For five peers and 20,000 turns:

| | before | after |
|---|---:|---:|
| load the full state | ~200 ms | ~8 ms |
| `MergeUpdatesV1` of the state and 500 updates | ~1.8 s | ~4 ms |
| apply the 20,000 updates newest first | ~3.1 s | ~12 ms |

A blocked struct now waits for the one clock it is missing instead of being
retried after every other struct, and merges infer each struct's parent by
following its origin chain once. Documents end up exactly as before, and as
in Yjs. Thanks to @melodysdreamj for the report and the proposed approach
(#311).

## v1.51.11

**Who is affected:** anyone reading ygo's record of live and deleted items
(`InsertSetFromDoc`, the delete set) after concurrent edits. `ToJSON` and
`ToXML` already matched Yjs.

**What changed.** When one peer deletes a nested type while another is still
writing into it, Yjs discards the late write. ygo kept it as a live item that
nothing could reach. It now discards it too, in V1 and V2, whether or not the
deleted container has been garbage collected. With garbage collection on (the
default), the discarded content is also no longer included when the document
is encoded.

**Do I need to do anything?** No. Documents saved by earlier versions load as
before.

## v1.51.10

**Crafted V2 updates can no longer pin a CPU core.** This affects servers
on v1.51.8 or v1.51.9 that apply V2 updates from untrusted peers. v1.51.8 added
a scan of an update's group headers before decoding. For JSON content in a V2
update, the scan did work proportional to the item's declared length, up to
about a million steps per item, without reading any input. An update of a few
dozen bytes could keep a core busy for seconds, and a crafted one for much
longer, before being rejected. The scan now skips that content in constant
time.

**Who is affected: anyone who stores rooms with `persistence.MemoryPersistence`,
`persistence.FilePersistence` or `persistence/sqlite` (for example through
`NewServerWithPersistence(persistence.NewLegacyAdapter(...))`), and anyone who
calls `Server.BroadcastUpdate` or runs a cluster relay.** Custom persistence
adapters are not changed.

**Large edits are stored, and so is everything after them.** These
stores check each update before writing it by decoding it on its own, and that
check held at most 100,000 structs waiting for state it did not have. Decoded
on its own, an update from a client whose earlier edits are already stored is
missing everything it builds on, so all of its structs wait. Any such update
of more than 100,000 structs, or a batch of smaller ones the server coalesced
past that count, was refused with `crdt: invalid update` although the room had
applied it. With the default write coalescing, the refused batch stayed queued
and each later edit joined it, so nothing more in that room was stored: the
room stayed in memory after its last peer left, and every edit since the
refused one was lost when it closed. The check now has no such limit. Updates
that do not decode are still refused.

**Large relayed updates reach every peer.** `BroadcastUpdate` ran the same
check, so it refused such an update with `ErrInvalidUpdate` after the room had
applied it, and a clustered node that received one from another node applied
it to its room but never sent it to its own peers. It now uses the stores'
check. `MaxPendingItems` still caps each room's document.

**Custom adapters.** A `VersionedPersistence` that checks updates by applying
them to a bare `crdt.New()` refuses the same updates; the `AppendUpdate` godoc
shows how to build the scratch document instead. No API or wire format
changes.

## v1.51.9

**Map updates avoid unrelated-key conflict scans.** New keys and replacements
immediately after their current winner bypass the scan; concurrent writes
resolve against the same key. XML attributes and child elements use separate
conflict orders, preserving child order regardless of update delivery order.
The public API and wire format are unchanged.

## v1.51.8

**Who is affected:** servers that apply updates from untrusted peers. Updates
encoded by yjs or ygo are unaffected by the behaviour change below.

**Repeated client groups now behave like yjs.** An update can carry more than
one wire group for the same client, although no standard encoder produces
one. ygo used to integrate every such group, and overlapping groups put
duplicate structs in the document, showed repeated text and moved the state
vector backwards, without an error. ygo now keeps only the last group for each
client and drops the earlier ones, exactly as yjs does, so both reach the same
document. Content that appears only in an earlier group for a client is no
longer applied. `MergeUpdates`, `DiffUpdate` and `EncodeStateVectorFromUpdate`
follow the same rule, so they agree with applying the update. (#305, #308)

**Crafted incomplete updates are cheap to reject again.** Since v1.51.7 the
pending-limit preflight kept a full decoder copy for each blocked wire group
when the missing dependency was present in the update but could never resolve,
for example in a dependency cycle. Such an update could allocate dozens of
times its own size before being rejected. Preflight now keeps only a compact
record per blocked group, so rejection costs at most about 11 times the
update's size, and updates that can resolve are still accepted. (#306)

**Upgrading.** No API change.

## v1.51.7

**Who is affected:** servers that store or exchange large full-document updates,
such as checkpoints from documents with many clients, where structs refer to
other structs later in the same update.

**Complete checkpoints no longer fail the pending limit.** ygo parked any
struct whose dependency had not been integrated yet, and counted it against
the limit on pending structs. A complete but large checkpoint could therefore
be rejected, so the document could not be loaded from it. ygo now resolves
dependencies inside the update first; only structs that are still missing
afterwards count against the limit. If an update is rejected, none of its structs are added to
the pending queue, but changes already applied before the rejection stay.
Incomplete or crafted updates are still rejected quickly and with little
memory. The pending limit, wire format and public API are unchanged. Thanks
to @kovaa-dev.

## v1.51.6

**Replacing a map value no longer scans unrelated keys.** Direct replacements
skip the shared-list scan when placed immediately after the key's previous
rightmost value. Concurrent and non-adjacent replacements retain conflict
resolution.

## v1.51.5

**Who is affected:** documents with long editing histories where a transaction
deletes many separate ranges, for example clearing scattered text or many
array items at once.

**Faster cleanup after deletes.** After each transaction ygo garbage-collects
the content it deleted. For every deleted range it used to scan the client's
history from the beginning; it now jumps straight to the right place. A pass
over 50,000 structs with sparse deletions went from about 212 ms to under a
millisecond. Nothing else changes. Thanks to @kovaa-dev for the fix.

**Upgrading.** No API change.

## v1.51.4

**Who is affected:** anyone using rich text (`YText` with formatting), embeds,
or `ApplyDelta`, especially alongside yjs clients.

**Formatting now behaves like yjs.** Inserting text or an embed with attributes
inside formatted text used to keep the surrounding formatting too; it now gets
exactly the attributes you pass, as in yjs. `Insert` with no attributes still
continues the formatting around it. `ApplyDelta` follows the delta exactly.

**Stale formatting is cleaned up after remote deletes.** When a collaborator
deleted all the text a format covered, ygo kept the leftover markers, so text
typed there later came out bold or italic unexpectedly. It now removes them the
way yjs does.

**What you might notice:**

- After a remote update to formatted text, you may see a second, local update
  and observer round with a nil origin: that is the cleanup, and it is broadcast
  like any edit. The default `UndoManager` records it, as yjs does.
- Servers applying many remote formatting edits to very large documents do more
  work per update (a walk of the text, as yjs does). Plain text is unaffected.

**Upgrading.** No API change.

## v1.51.3

**Who is affected:** anyone whose documents get concurrent text inserts, once
a peer receives several of one client's inserts in a single apply: a late
joiner's sync step 2, an offline client catching up, a server loading a stored
state. Any state that peer then encodes (a sync step 2 it answers, a compacted
log, `RunGC` followed by an encode) passes the problem to every peer that
loads it.

**Concurrent inserts could end up in different places on different peers.**
Applying an update merged adjacent items from one client into a single item
whenever their clocks were contiguous and nothing sat between them. Yjs merges
two items only when the right one was inserted directly after the left one and
both were inserted toward the same right neighbour (their right origin),
because the merged item keeps only the left item's origins. ygo did not check
the right origins. The peer that merged them then placed the next concurrent
insert inside that run differently from the peers that had received the items
one at a time, and any state it encoded gave the right item's characters a
right origin they never had, so ygo and Yjs alike decoded them elsewhere.
`RunGC`'s tombstone merge had the same gap and could move live text whose
origin was inside the second tombstone.

Both merges now require the right item's origin to be the left item's last
character and the two right origins to be equal, as `Item.mergeWith` does.
Items that do not qualify stay separate, so such a document keeps a few more
items than before.

**Upgrading.** No API or wire format change. A state that an earlier version
already encoded or compacted keeps its merged items and their wrong right
origins: this release stops new ones from being written but does not repair
stored ones.

## v1.51.2

**Who is affected:** servers and clients that call `GetText`, `GetArray`,
`GetMap` or `GetXmlFragment` only after applying updates, for example after a
sync step.

**Edits that arrived out of order could vanish.** If an update for a document
root arrived before an edit it depends on, and the code then accessed that root
for the first time before the missing edit arrived, the waiting update was
attached to a placeholder and never showed up. That peer stayed different from
everyone else for good. Accessing a root now picks up waiting updates too.

**Upgrading.** No API change.

## v1.51.1

**Who is affected:** anyone using `UndoManager` or `YArray.Move`, and anyone
exchanging V1 updates with yjs peers that carry legacy JSON content.

**Undo no longer touches other people's edits.** Undo groups edits made close
together into one step. That step used to cover every change in its time
span, including a collaborator's insert that arrived in between, so pressing
undo could delete their work. It could also overwrite a map entry a
collaborator had changed since. Undo now tracks exactly which edits it
recorded, as yjs does, and leaves everything else alone. Every transaction
also claimed to be local, so a default `UndoManager` recorded remote updates
as your own; `Transaction.Local` is now `false` for applied updates.

**Undo restores nested content.** Deleting an entry that held a nested text,
map or array and pressing undo brought it back empty. It now comes back with
its contents. Edits inside nested types are now recorded for undo too, and
undoing two quick edits on a fresh document no longer leaves the first behind.

**`YArray.Get` no longer panics after undo, redo or a move.** Reads could
crash with an index out of range, or return the wrong element. Undoing a move
could also make the element disappear from reads while still counting in
`Len`.

**V1 legacy JSON content is readable both ways.** Older yjs content stored as
JSON failed to decode in the V1 format, in either direction. It now matches
yjs, and data an older ygo stored in its previous format still loads.

**Staging a type into itself panics instead of crashing later.**

**`YArray.Move` fixes.** Moving an element you already moved now takes effect,
undoing the delete of a moved element puts it back where you moved it, and
array change events now report undone moves, so an editor bound to the events
stays in step.

**`RunGC` no longer makes maps diverge.** Garbage collection could merge
deleted entries belonging to different keys, after which peers disagreed on a
key's value.

**A map write could vanish on other peers.** Setting a key whose previous
value arrived from yjs as a merged run could keep the new value locally while
every other peer dropped it. Copying text with `ApplyDelta` also lost embeds;
both now behave as in yjs.

**Undo matches yjs more closely**, including which value wins when two
collaborators' restored values compete for one key.

**XML and JSON edge cases.** An XML node can no longer be put into two parents
at once, legacy JSON attributes read correctly, and Go values that JSON cannot
represent (functions, channels) are rejected instead of silently replacing the
whole value with `null`.

**Upgrading.** No API change, but check these behaviour changes:

- Observers reading `Transaction.Local` now see `false` for remote changes.
- `Undo`/`Redo` skip steps that would no longer change anything, so one call
  may undo an older step, and they return `false` when nothing changed.
- Something inserted and deleted within one undo step stays deleted on undo.
  Call `StopCapturing` between the two if you want separate steps.
- XML `Insert` panics on a node that is already attached or staged elsewhere
  (including a child of a detached node you never attached: delete it from that
  node first), and text inserts panic on functions, channels or shared types
  passed as values. Both used to be
  accepted and corrupted the document.
- **Rolling upgrades:** ygo 1.51.0 and older cannot read V1 updates carrying
  legacy JSON content written by this version. Upgrade all nodes before
  relaying such documents in V1, or use V2.

## v1.51.0

**Who is affected:** anyone who applies *merged* updates one at a time with
`ApplyUpdateV1` or `ApplyUpdateV2` — for example a custom persistence adapter
that replays its stored log on load, or a peer that receives the output of
`MergeUpdatesV1` / yjs `mergeUpdates`. If your adapter rebuilds documents by
merging its whole log first (every adapter bundled with ygo does), you were not
affected on load. Applications that compact a stored log by merging rows were
affected, and so were yjs clients loading a snapshot such a document produced.

**What went wrong.** Merging two updates from the same client that are not
consecutive — say its 1st and 3rd edits — produces an update with a marker
saying "clocks withheld here". ygo read that marker the wrong way round, as
"the receiver already has these". So when the 2nd edit arrived, ygo believed it
already had it and threw it away. Nothing reported an error; the document was
just missing that edit, permanently. Worse, a snapshot of that document
(`EncodeStateAsUpdateV1`) was malformed, and yjs threw a `TypeError` loading it.

The websocket server can produce these merges itself: it batches persistence
writes, and when several goroutines commit to one room concurrently their
updates can reach the batcher out of order.

**What changed.** Edits after the marker now wait until the missing range
arrives, then apply — the same outcome as yjs, in either arrival order.

**Upgrading.** No API change. Documents already rebuilt with an edit missing
are not repaired by upgrading; if the original update log is still stored,
reloading from it with this version restores the edit.

**Also fixed: the V1/V2 format converters.** `UpdateV1ToV2` and
`UpdateV2ToV1` only worked on a document's *first* update. Anything later — an
ordinary incremental edit, or an update that only deletes — came back as an
empty update, with no error. If you convert updates between formats at an edge
(for example to talk to a V2 client), those edits never reached the other side.
Both now produce exactly the bytes yjs's own converters do.

**Also fixed: snapshots taken while an update is waiting.** When an update
arrives before one it depends on, ygo holds it until the missing one shows up.
`EncodeStateAsUpdateV1`/`V2` used to leave held updates out, so a snapshot
taken in that window — a compaction, or a sync reply to a new peer — lost them
for good. Snapshots now include them, byte for byte as yjs does. Thanks to
@sjawhar for the report and reproduction.

## v1.50.0

**Who is affected: nobody, unless you choose to be.** This release adds a
second way for `cluster/redis` to move updates between nodes. The existing way
is the default and is unchanged — if you do not set the new
`Config.Transport` field, your cluster behaves exactly as it did in v1.49.x,
down to the Redis commands it issues.

**What you may want to opt into.** Until now, a multi-node deployment relayed
updates over Redis pub/sub, which is *at-most-once*: if a node cannot keep up
with the stream of messages — a slow moment, a network blip, Redis
disconnecting a client whose buffer overflowed — the messages it missed are
gone. Nothing reports it. Because collaborative updates depend on each other,
one missed update quietly parks every later edit from that same client on that
node, and the node only catches up when the room is next loaded from storage.
On a busy room that is never loaded again, so it never catches up.

`Transport: Streams` replaces that mechanism with Redis Streams, which keep
recent messages instead of forgetting them. A node that falls behind, restarts,
or joins late reads what it missed instead of losing it.

**What it guarantees, precisely.** Delivery is at-least-once **within the
window Redis is asked to retain** — `min(StreamRetention, StreamMaxLen ÷ your
publish rate)`, 60 seconds and 4096 messages per room by default. This is not a
no-loss guarantee and we will not describe it as one: the retained history is
trimmed at both ends, so a node that falls further behind than the window loses
whatever was trimmed underneath it. The difference from pub/sub is not that
loss became impossible. It is that loss became **bounded and visible** — a new
`Relay.StreamStats()` counter, `Gaps`, goes non-zero when it happens, and a
single `Gaps` means the window was too small for how far behind that node
actually got. Size the window for the worst delay you intend to survive: a
deploy rollover, a long garbage-collection pause, a node restart.

One limit on that visibility, stated plainly: `Gaps` detects a jump only after
the process has seen a baseline for the publishing node, and those baselines
live in memory. A relay that has just restarted takes whatever sequence number
it reads first as its baseline, so anything trimmed away **while it was down**
leaves `Gaps` at zero. Loss over a reader's own downtime is bounded by the
retention window rather than reported — which is the other reason to size the
window for your restart and deploy times.

**What it costs, and why pub/sub is still here.** Publishing to pub/sub costs
Redis nothing: it hands the message to whoever is listening and forgets it.
Writing to a stream is a real write — it replicates, it goes into your AOF/RDB
if you have persistence on, and it holds memory proportional to
`retention × update rate × update size` for every room on the node (roughly
800KB per busy room at the defaults). Reading costs a small steady stream of
commands even when nothing is happening, and that cost **grows with how many
rooms a node holds**: each reader issues one `XREAD` per 512 stream keys, and
each room has two, so an idle node costs `Readers × ceil(2 × rooms ÷ Readers ÷
512) ÷ ReadBlock` commands per second — 16 per second at the defaults for a
node under about a thousand rooms, and roughly 160 per second at ten thousand.
Size Redis from the formula rather than from the small-cluster figure.

**Size Redis for every room you have ever used, not for the rooms in use at
once.** The retention window bounds how big each room's stream gets; it does
not bound how many streams exist. This release sets no expiry on stream keys,
and the trimmer only visits rooms a node currently holds, so once a room has
gone quiet everywhere its two keys stay where they are, holding their last
window, for as long as that Redis instance lives. If your room names are a
bounded set of documents, that is a one-off ceiling you can multiply out. If
they are per-session or per-tenant and unbounded, budget for the whole history
or delete the keys from an operations job in the meantime. Expiring idle keys
automatically is the intended fix and is tracked in #248.

So pub/sub is **not deprecated and is not going away**. At-most-once is a
legitimate choice when your rooms are hot, your Redis is sized for fan-out
rather than for writes, and catching up from storage on reload is good enough
for you. Choose Streams when a missed update between reloads is not acceptable
to you, and pay for it in Redis memory and write throughput.

**Migrating a live cluster without splitting it.** A mixed cluster delivers in
one direction only. A Streams node does not publish to pub/sub, so a pub/sub
node never sees its edits — that half is what matters, and it is why switching
a running cluster straight over would leave half of it deaf for the length of
the rollout. The other half crosses: this release does not gate the *receiving*
side on the setting, so a Streams node still subscribes to its rooms' pub/sub
channels and does apply what a pub/sub node publishes. Do not rely on that —
it means a half-migrated cluster is one-way rather than symmetric, and it also
means choosing Streams does not by itself remove the pub/sub connection from
the node's Redis footprint. Gating the receiving side too is tracked
in #249.

The way through is the third setting, `Transport: Both`, which publishes to and
reads from both mechanisms at once:

1. Roll every node from the default to `Both`.
2. Once no pub/sub-only node is left, roll every node from `Both` to `Streams`.

Reverse the two steps to go back. `Both` needs no deduplication — receiving an
update twice is harmless, because applying the same update again does nothing —
so there is no window during the rollout where correctness depends on the order
you restart your nodes. It does double the publish work, so it is a transition
state rather than somewhere to stay.

**Two things to know before you turn it on.**

- **Redis Cluster is not supported**, and for the Streams tier that is
  deliberate rather than unfinished. Reading many rooms in one command requires
  every one of them to live on the same Cluster shard, and pinning them there
  would put each node's reader count into the key names — so two nodes
  configured slightly differently would read and write *different* streams for
  the same room and never notice. Single-node Redis or Sentinel, as before.
- **Leave `Config.NodeID` unset unless you have a reason not to.** By default
  each process gets a fresh random identity, which means a restarted node
  reads back its own last window of writes from Redis and recovers them. A
  fixed `NodeID` makes the node recognise and skip its own messages, so its
  own pre-restart writes have to come from storage instead.

**What to watch.** `Relay.StreamStats()` is new and separate from the existing
`Relay.Stats()`. Alert on `Gaps` **appearing at all**; alert on a sustained
*rate* of `Stalled` (a room's local consumer cannot keep up) or `Deferred`
(rooms being read before they are ready). `Trimmed` and `Restarts` are
informational — the second one exists so that a node restarting is never
miscounted as data loss. `Replayed` is a **batching gauge, not an alarm**: it
counts the entries a reader merged into one update instead of pushing them one
by one, so any room taking more than about four remote updates a second shows a
permanent rate at the default read interval, and that is the tier working
normally. Use it to watch inbound volume and to see catch-up bursts stand out
against a room's own baseline; do not put a threshold on it.
[docs/CLUSTERING.md](docs/CLUSTERING.md) has the full posture.

**One note for anyone who ran this from the branch before release.** The stream
key layout changed late in development — the sync/awareness marker now comes
before the room name, so that a room whose name begins with `a:` cannot collide
with another room's presence stream. A pre-release build's streams will not
line up with a v1.50.0 build's. Nothing released was ever affected.

**Nothing else changed.** No existing signature, default, or Redis command
moved. Closes #206.
## v1.49.5

**Who is affected: anyone using `provider/client` with `Options.Token` against
a server that can reject it.** If you do not set `Token`, nothing here changes
for you.

v1.49.3 fixed a rejected authentication token being sent twice. It fixed most
of it. The client announces its token and sends its opening sync message
without waiting, and v1.49.3 taught both of those writes to notice a rejection
that had already arrived. But the client also *answers* the server: when the
server asks what the client has, the client replies — and that reply is sent in
the same instant the rejection may be arriving. When it was, the reply failed to
send, the failure looked like an ordinary network glitch, and the client
reconnected with the same refused token.

So the symptom is the same as before, through a different door: **two failed
authentication attempts instead of one**. As before there was no infinite
retry, no hang, and no data loss — `Connect` still returned `ErrAuthRejected`
and stopped. It matters if your server counts failed authentications toward
rate-limiting or account lockout.

**What changed.** The check now lives in one place that every send goes
through, instead of being attached to two of them. There turned out to be five
such sends, not the two the previous fix hardened — a test that simply counts
them now fails if a new one is added without the check, which is how this
problem reached a release twice.

The same change removes a subtler problem in the previous fix: it read the
connection directly while the client's own reader was already reading it, which
the WebSocket library does not allow. That is also why it worked only
sometimes — the two readers competed for the very message the check needed. It
now asks the existing reader instead.

**Present since v1.48.0**, and only narrowed by v1.49.3. It kept failing our
own test suite intermittently after that release, which is how it was caught.
## v1.49.4

**Who is affected: anyone using the built-in `websocket.MemoryPersistence` whose
compaction can fail.** In practice that means a corrupt stored record the merge
cannot fold. If your folds succeed, nothing here changes for you — the healthy
path is byte-for-byte the same cadence it always was.

`MemoryPersistence` batches its housekeeping: every so many writes it folds a
room's accumulated update records back into one. When that fold failed, it was
retried on *every* subsequent write instead of waiting for the next batch. Each
retry re-read and re-merged the whole log — work the previous failure had
already shown would not succeed, over a log that only grew.

The result was quadratic: with the fold failing, 800 writes cost 791 compaction
attempts and merged 320,355 records. It is now 7 attempts and 1,270 records. The
saving grows with the workload — 33× less merge work at 100 writes, 252× at 800.

**No data was ever at risk.** A fold that fails leaves the records exactly where
they were, and an un-folded record is still a stored record that still loads.
This was a cost problem — wasted CPU on a store that was already unhealthy —
not a correctness one.

**What changed.** Each consecutive failure now doubles the number of writes
before the next attempt, up to 64× the normal interval, and the first success
puts it straight back to normal. It stays capped rather than backing off
forever, because a fold that never runs is a log that never shrinks: a store
that recovers has to be noticed, and the un-folded backlog has to stay bounded.
Counting in writes rather than seconds means an idle room does not retry at all,
and a recovered one is retried as soon as it is being used again.

Explicit `Compact` calls, `LoadDoc`, and `Server.CompactEvery` are unchanged —
they always fold on demand, and `Server.CompactEvery` already had its own
spacing.

**Present since v1.49.0.** Closes #239.

Also in this release: the pure-Go SQLite driver behind `persistence/sqlite` and
the offline client's local store moves from `modernc.org/sqlite` v1.34.5 to
v1.39.0, picking up five minor versions of upstream fixes. That is as far as it
can go for now — the next release requires Go 1.24 and the current one requires
Go 1.25, against this module's Go 1.23 floor. Raising the floor would break
consumers still on 1.23, so it stays where it is.

## v1.49.3

**Who is affected: anyone using `provider/client` with `Options.Token` against a
server that can reject it.** If you do not set `Token`, nothing here changes for
you.

A rejected authentication token could be sent to the server twice instead of
once. The client still gave up correctly after that — `Connect` returned
`ErrAuthRejected` and stopped — so there was never an infinite retry loop, a
hang, or any data loss. The practical impact is that a client with a bad
credential made two failed authentication attempts, which matters if your server
counts those toward rate-limiting or account lockout.

**Why it happened.** The client announces its token and then immediately sends
its opening sync message, without waiting for a reply. Both of the ways a
rejection is recognised arrive on the *receiving* side. When the server rejected
the token and closed fast enough, the client's second message failed to send, it
never got as far as reading, and a refused credential looked like an ordinary
network glitch — so it reconnected and tried the same token again.

The rejection was not lost; it was sitting unread. A failed send does not mean
the other side has stopped talking. The client now checks for it before deciding
a failure was retryable.

**Present since v1.48.0**, and in every release since. It surfaced as an
intermittent CI failure that the existing test could not reproduce on demand;
the new test forces the exact timing every run.

**Upgrade notes:** none. No API change, no behaviour change for anyone not using
`Token`.

## v1.49.2

**Who is affected: nobody's running code.** This release changes no library
source — `crdt`, `provider`, `cluster`, `persistence` and `mobile` are
byte-identical to v1.49.1. It ships one corrected benchmark file. If you are
upgrading for a fix, you already have it.

It is tagged so the corrected measurements have a version to cite.

**What changed.** The benchmark suite added in #180 could not see the cost it
was pointed at, in three separate ways, and that mattered: it agreed with the
performance claims in #189 rather than testing them, so one proposed
optimisation was implemented and reviewed clean before measurement showed it
made the common path slower.

- The suite's original observed-transaction benchmark is blind by construction.
  A single client appending merges into a handful of items, so its walk is
  effectively O(1) regardless of document size.
- Its replacement measured a document that grew while being measured, so the
  result described `b.N` rather than the document size it named. One figure was
  16x artifact.
- Its fixture was quadratic, which put realistic document sizes out of reach.
- The delete-set benchmark sampled 1/10/100/1000 ranges and skipped 0/2/4/8/16,
  which is where every real workload sits.

**What it produced.** With a benchmark that measures the right shape, the
performance epic went from nine asserted findings to one large measured one —
building an observer's delta costs roughly 1000x the edit itself on a
100k-item document — plus two rejections and three claims recorded as
unverified. #189 now carries all of it, and #181, #184, #185 and #188 are
closed into it.

**Upgrade notes:** none. There is nothing to migrate and no behaviour change.

## v1.49.1

**Who is affected: anyone whose documents have deletion history and who loads
them through `ApplyUpdateV2`.** That is most persistence backends, since
`encode_state_as_update_v2` / `encodeStateAsUpdateV2` is the usual on-disk
format. If your documents were written by `yrs` or by `yjs` and have ever had a
nested shared type deleted, ygo has been reading them **incompletely**, with no
error returned.

This is a data-loss fix. Upgrade before your application persists anything it
read back through `ApplyUpdateV2`, because writing a partially-decoded document
back over its source destroys the part that did not decode.

- **`ApplyUpdateV2` silently dropped content on GC structs (#231).** The GC
  branch recorded the collected clock range in the delete set but never
  occupied that range in the client's struct list, so every later struct from
  that client looked like a clock gap and was parked in the pending queue
  permanently — waiting on a predecessor that was already present in the same
  update. Returned `nil` while doing it. Measured on 94 real `yrs`-written
  documents: yjs read 974 nodes, ygo read 535, and 63 of 94 documents were
  wrong. `ApplyUpdateV1` was never affected, and the fix makes V2 follow the
  V1 path exactly.

- **Conformance fixtures now cover GC structs (#232).** None of the 202
  pre-existing V2 fixtures contained one, which is how #231 reached a release.

**If you have already persisted a partially-decoded document:** upgrading does
not undo that. Check your storage for a soft-delete or object-version window
and restore the pre-overwrite copy. A cheap guard worth adding regardless of
this fix: after decoding a full-state update, treat `doc.PendingStats().Items
> 0` as a failed load rather than a smaller document, and refuse to write it
back.

## v1.49.0

**Who is affected:** three separate audiences, so read the one that is you.

- **The `MemoryPersistence` performance fix (#186)** affects only callers who
  explicitly construct `websocket.MemoryPersistence`
  (`websocket.NewMemoryPersistence()`) — **not** every deployment. A fresh
  `websocket.NewServer()` has no persistence adapter at all, and nothing under
  `provider/`, `cmd/`, or `examples/` constructs `MemoryPersistence` outside
  its own tests; you have to opt into it via `NewServerWithPersistence`.
- **The shutdown durability fix (#229)** affects **anyone running
  `provider/websocket` with any persistence adapter at all**, in the default
  configuration. If you call `Server.Shutdown` on a server that has peers
  connected, you were losing committed transactions.
- **The `provider/client` follow-ups (#228)** affect anyone using
  `provider/client`, the embeddable sync client shipped in v1.48.0. One of
  the three is directly visible on the *server* side too: every graceful
  client disconnect was logging as an abnormal closure (code 1006).

**What you must do:** nothing — all three are drop-in fixes with unchanged
constructors and signatures. The write path gets cheaper (see the trade
below), `Shutdown` gets more honest, and `provider/client` disconnects now
look like what they are.

### Fixed: `MemoryPersistence` re-merged the whole document on every write (#186)

**The bug.** `MemoryPersistence.StoreUpdate` ran
`crdt.MergeUpdatesV1(existing, update)` against the room's **entire**
accumulated state on every incremental write — an O(document) cost per write,
so a session of N updates cost O(document²) overall. `PersistenceAdapter`'s
own doc warns adapters not to do exactly this; the built-in adapter was doing
it.

**The fix.** `MemoryPersistence` now delegates to `persistence.MemoryPersistence`
+ `persistence.LegacyAdapter` (`KeepVersions = 1`) instead of re-merging by
hand: each write **appends** the update — O(update), not O(document) — and
the room folds its own backlog into one blob every `CompactEvery` writes
(new field, default 500, matching `provider/client`'s own compaction
default). The O(document) fold still happens, but only once per
`CompactEvery` writes instead of on every single one.

**Measured**, old merge-on-write vs. new append-then-compact, timing a single
`StoreUpdate` against a room already holding N updates:

| Updates already in room | Before | After | Improvement |
|---|---|---|---|
| 100 | 13,975 ns/op | 1,457 ns/op | 9.6× |
| 1,000 | 132,871 ns/op | 1,710 ns/op | 77.7× |
| 10,000 | 1,676,329 ns/op | 4,653 ns/op | 360× |

**Read the acceptance bar honestly, not generously.** #186 asked for "flush
cost no longer grows with doc size." Taken literally, that is **not fully
met**: per-write cost is now `append + O(document)/CompactEvery`, so it still
grows with document size — the growth constant is divided by `CompactEvery`
(500 by default), not eliminated. It *is* met in the sense that actually
matters day to day: cost no longer grows **per write** in proportion to the
document, because most writes are a cheap append and only one in
`CompactEvery` pays the fold. Flat, constant-time writes aren't achievable
for this storage model at all — `LoadDoc` has to keep returning the whole
room as one V1 blob, so any bounded-record scheme must periodically fold the
full document, and that fold is inherently O(document). See
[docs/PERSISTENCE.md](docs/PERSISTENCE.md) for the same framing in the
adapter's own docs.

**The trade, stated plainly:** `LoadDoc` is no longer O(1). It now folds
whatever records the room still holds — bounded by `CompactEvery` — and
persists that fold, so subsequent loads are cheap again until the log builds
back up. Writes are continuous and loads happen once per room residency, so
this is the right direction to trade in, but it is not free.

**Two corrections to the issue, verified against the code, worth knowing if
you read #186 directly:**

1. It calls `MemoryPersistence` "the default adapter." It is not.
   `websocket.NewServer()` is documented as shipping with no persistence at
   all, and the type is opt-in via `NewServerWithPersistence`.
2. Its acceptance criterion points at a benchmark
   (`BenchmarkMemoryPersistence_FlushVsDocSize` in `persistence/`) that
   measures a **different type** (`persistence.MemoryPersistence`) on a
   **different path** (`LoadDoc`, not `StoreUpdate`) than the one this issue
   is actually about. This release adds
   `BenchmarkWSMemoryPersistence_StoreUpdateVsDocSize` in
   `provider/websocket`, which measures the type and path #186 is actually
   about — the numbers above come from it.

### Added: `Compact`, `CompactEvery` (#186)

New exported surface on `MemoryPersistence`, which is why this ships MINOR
rather than PATCH even though it's a bug fix — nothing existing changes
behaviour or signature.

- **`Compact(ctx, room) error`** folds a room's appended records into one
  now, on demand. It also satisfies the optional `CompactableAdapter`
  interface, so `Server.CompactEvery` and the server's on-unload compaction
  work against `MemoryPersistence` too, additively on top of its own
  threshold.
- **`CompactEvery int`** (field) sets the self-compaction threshold; 0 or
  less means the default of 500.

**Deliberately not added:** `StoreUpdateContext`. An in-memory append has
nothing to abort, so implementing the context-aware `PersistenceAdapterContext`
variant would only cost writes — it would newly satisfy that interface and
switch the server's persistence worker onto its cancellable-ctx path, where
the coalescing-disabled path's final shutdown drain reuses a ctx a separate
goroutine cancels concurrently with that same drain. A committed update still
sitting in the queue when that race goes the wrong way is discarded with only
a log line. Measured while this was still in the branch: 51-151 of 200
concurrent writes dropped across 20 trials during a concurrent `Shutdown`,
attributable to this method.

That figure is **not** a claim that removing it makes such a `Shutdown` race
lossless. A separate, pre-existing gap in the coalescing-disabled shutdown
drain — it drains its queue exactly once and exits, whatever the adapter —
drops writes under this same repro shape regardless of which
`PersistenceAdapter` is behind it. What this removal fixes is specifically the
extra, compounding loss this method caused on top of that. The underlying gap
was filed as #229 and is fixed separately in this same release — next.

### Fixed: transactions committed during `Shutdown` were silently dropped (#229)

**This one affects everybody with persistence configured, in the default
configuration**, and is unrelated to `MemoryPersistence`. It was found during
the whole-branch review of #186 and verified as pre-existing against v1.48.0.

**The bug.** Each room's persistence worker exited on `Server.Shutdown` by
draining its 256-slot queue **once** and returning. Its producer — the
`doc.OnUpdate` observer — watched only the room-teardown signal, never the
server's shutdown signal. And `Shutdown` closes the shutdown signal as its
*first* act but the peer connections much later, so peer read loops keep
committing for the entire close-connections-and-join window. Every
transaction committed after that one-shot sweep went into a buffer nobody was
reading, and disappeared — no error, no counter, not even a log line. The
package's own doc comment promised the opposite: *"draining any buffered
updates before returning so that no committed transaction is silently lost."*

This is the same shape as the relay-side [#202](https://github.com/reearth/ygo/issues/202)
fixed in v1.46.0: `Shutdown` winding a consumer down while producers were
still producing.

**The fix — and why it is not the obvious one.** The tempting shape is to
quiesce the producers first and let the worker exit once they are provably
gone. We deliberately did not do that. Producers here are peer read loops with
no join point, `ServeHTTP` handlers that can register mid-shutdown, and any
caller holding a `*crdt.Doc`; "provably gone" is not provable, and a wrong
guess there turns silent data loss into a **hung `Shutdown`** — a strictly
worse failure. `Shutdown`'s ordering is therefore completely unchanged.

Instead the handoff itself was made race-free. The worker now closes a new
per-room retirement latch as the **first** act of every exit path — before its
final drain, not after — which leaves the producer exactly two cases and no
third:

1. the send completed while the latch was open, so `close(latch)` and
   therefore the final drain that follows it both happen after the send: the
   drain is guaranteed to pick the update up;
2. the latch is already closed, which a `select` on a closed channel always
   observes with certainty: the committing goroutine performs the write
   itself.

The producer's escape hatch (needed so a full buffer can't wedge a committing
transaction once the worker is gone) still exists — it now has a durable
destination instead of the floor.

**Also fixed, the second half of #229:** the coalescing-disabled path passed
the worker's **cancellable** context — the one a sibling goroutine cancels on
shutdown — to its final drain, so every `PersistenceAdapterContext`
implementation (`persistence/sqlite` via `NewLegacyAdapterContext`, and any
adapter that honours `ctx`) returned `ctx.Err()` and discarded the write.
Measured at 51-151 of 200 concurrent writes dropped per trial. Both paths'
final flushes now use `context.Background()`, and a store aborted by
cancellation is **retained** and re-stored on the exit path rather than
dropped — the same retain-and-re-flush rule the coalescing path already
applied to an unflushed batch. Cancellation still aborts a write already in
flight when shutdown begins, so it no longer decides which committed
transactions count.

**Read that last point precisely — it is a trade, not a free win.** Because the
final flush and the retained re-stores now run under `context.Background()`, a
`StoreUpdate` that never returns wedges that room's worker at exit where it
used to be cancelled out of the way. `Shutdown` does not hang on it — every
wait is bounded by the caller's context — but it now returns `ctx.Err()` in a
case that previously returned `nil` by discarding your data. If you have a
`Shutdown` deadline and an adapter that can block indefinitely, you may start
seeing `context.DeadlineExceeded` where you saw success before. That is the
honest signal replacing a silent lie.

There is a **second, unrelated cause** of that same error, so do not read it as
"my adapter is wedged": `Shutdown`'s new wait counts *every* committing
goroutine, not only the ones performing a write themselves. Code that holds a
retained `*crdt.Doc` and commits in a tight loop keeps that count above zero for
as long as it runs, so `Shutdown` burns its whole deadline with nothing stuck
anywhere. Stop your writers, not just your connections, if you want `Shutdown`
to return early.

**`Shutdown` now joins the writes it can see.** A transaction committed during
`Shutdown` may arrive too late for its room's worker, in which case the
committing goroutine performs the adapter write itself. `Shutdown` waits for
those to finish (bounded by your ctx) before returning — otherwise the fix
would only narrow the loss window, since the usual `srv.Shutdown(ctx)` followed
by returning from `main` would kill the process mid-write.

**The residual, stated plainly: this does not make `Shutdown` lossless, and
cannot.** A transaction that *begins* committing after `Shutdown` has observed
its last in-flight write is not covered. The producers are peer read loops and
any code holding a `*crdt.Doc`; the server has no way to join them, and
inventing one would risk a `Shutdown` that never returns — a worse failure than
the one being fixed.

What is guaranteed is narrower, and every one of its qualifiers is real:

> **Stop accepting new WebSocket connections before calling `Shutdown`.** Then,
> provided `Shutdown` returns `nil`: for every room that was present and had
> finished loading when `Shutdown` began, any commit whose `Transact` returned
> before `Shutdown` returned has been handed to the adapter — the write
> attempt completed and was not abandoned mid-flight. Whether the adapter
> *accepted* it is a separate question this does not answer: adapter errors
> and panics are logged, not propagated, so this is not an unconditional
> durability claim.

The precondition is not decoration. `Shutdown` snapshots the room set once and
skips any room still mid-load at that instant, and `ServeHTTP` has no shutdown
gate — so a connection accepted while `Shutdown` runs can create a room, or
finish loading one, after the snapshot, and `Shutdown` never waits on that
room's persistence worker. A commit into it can return from `Transact` with the
update merely buffered, and `Shutdown(ctx)`-then-exit kills the drain. That
behaviour predates v1.49.0; it is called out here because everything above
would otherwise read as promising against it.

Nor is "provided `Shutdown` returns `nil`" decoration. Every wait inside
`Shutdown` is bounded by the caller's `ctx`, not by the work actually
finishing — a deadline that fires mid-drain returns `ctx.Err()` while a final
flush or a stranded write may still be in flight, landing or not with no way
for the caller to tell. And "handed to the adapter" is exactly that, no
more: an adapter error or a recovered panic while storing a commit is logged
(see `persistStranded`'s and the persistence worker's own doc comments) and
the write abandoned right there, never propagated through `Shutdown`'s return
value. A `nil` `Shutdown` tells you every in-scope commit's write attempt
completed without being abandoned mid-flight — it cannot tell you the
adapter accepted any of them. A caller who needs that stronger property has
to get it from the adapter itself.

**What this costs you.** A straggler write is synchronous for the goroutine
that committed it and bypasses coalescing, auto-versioning, and compaction. It
also delays that update's relay fan-out, since the persistence observer runs
before the relay observers. And it writes for a room the server may already
consider gone — including, if you retain a `*crdt.Doc` past teardown,
indefinitely; before #229 those commits were silently dropped instead. Adapters
whose `Compact` mutates state keyed by room name should serialise by name; see
`CompactableAdapter`'s godoc and [docs/PERSISTENCE.md](docs/PERSISTENCE.md).

**Tested both directions**, because the failure mode of a bad fix here is a
hang rather than a loss. Sequenced (not raced) regression tests commit while
the worker is parked immediately past its final drain and assert the update
reaches the adapter, with coalescing enabled *and* disabled; a second pair
parks the adapter inside the stranded write itself and asserts `Shutdown` has
not returned, then that a wedged one still surfaces as the caller's deadline.
Against them: `Shutdown` must still return promptly for rooms with no peers at
all — idle-resident and `Apply`-created — where no producer will ever appear.

### Fixed: `provider/client` follow-ups from the #165 review rounds (#228)

**Who is affected:** anyone using `provider/client` (v1.48.0's embeddable
sync client). Three independent, previously-deferred fixes, none touching a
public signature — the most visible one is server-side: every graceful
`provider/client` disconnect was logging as an abnormal closure (code 1006)
on any server it talked to, ygo's own included.

**`Client.Close`, called a second time, always returned `nil`.** `closeErr`
was a variable local to `Close`, re-declared fresh on every call — including
repeat calls, where `closeOnce.Do` is a no-op that never touches it — so the
first call's real result (whatever the owned store's `Close` actually
returned) was silently replaced by a fresh, untouched `nil` on every call
after the first. It is now cached on the `Client` itself and returned
consistently, first call or fifth.

**`Client.maybeCompact` could lose a concurrent write count.** It read
`storeWrites` via `Load` and then reset it unconditionally via `Store(0)`,
discarding any `Add(1)` from a concurrent `onDocUpdate` — a local edit
landing in that window, from either the caller's own goroutine or the loop
goroutine — that happened to arrive between the two calls. It now consumes
exactly its threshold via `Add(-threshold)`, which cannot lose a concurrent
increment on either side of it. The impact was compaction cadence drift — a
few extra updates before the next fold — never lost data.

**`Close`'s teardown never sent a WebSocket close frame.** Tearing down via
a bare `conn.Close()` tells the peer nothing: from `ReadMessage`'s point of
view, a deliberate disconnect is indistinguishable from a crash or a severed
network path, and ygo's own server (like most implementations of the
ordinary WebSocket close handshake) logs that as an abnormal closure — on
every ordinary disconnect, not only real failures. `runLoop`'s teardown now
sends `WriteControl(CloseMessage, CloseNormalClosure)` before `conn.Close()`,
the same thing a graceful `gorilla/websocket` client is documented to do,
so the peer's read loop sees a proper close instead of a bare I/O error.
Two things worth knowing precisely, not generously: that frame goes out on
**every** exit from `runLoop`, including a rejected-auth or read-error exit,
always carrying the same `CloseNormalClosure` code — so read it as "this
client is done writing," not as a claim that the disconnect was clean. And
the frame's own write is bounded by `closeDrainTimeout` (2s), not the
10s handshake-path timeout the first version of this fix used by mistake —
a backpressured-but-alive peer could otherwise have added up to 10 seconds
to `Close`'s return latency, right where the design intent for this
teardown path was already 2 seconds.

### Documentation drift, fixed alongside

`docs/ARCHITECTURE.md`'s package dependency graph had not been redrawn since
v1.19: it showed only `provider/{websocket,http}` and omitted five packages
shipped since — `persistence/`, `cluster/`, `mobile/`, `provider/webhook`,
and `provider/client`. Every arrow in the replacement was verified against
real imports with `go list` across 14 packages, which confirmed one arrow
most readers would draw wrong: `awareness/` does **not** import `crdt/`.

Three further drifts were found while auditing the rest of that file, and are
fixed here rather than filed:

- **"Garbage collection" documented an API that does not exist.** It told you
  to write `doc.GC = true` / `doc.GC = false`. `Doc` has no exported `GC`
  field — the flag is set at construction, `crdt.New(crdt.WithGC(false))`.
  Code copied from that section would not have compiled.
- **The same section described only half the behaviour.** Automatic
  collection is **suspended for as long as any `UndoManager` is registered**
  (undoing a deletion re-inserts a copy of the deleted content, so that
  content has to still be there) — worth knowing, because it means a
  long-lived undo manager keeps deleted content alive. And `crdt.RunGC` does
  tombstone reclamation (#166): it replaces deleted content with
  `ContentDeleted` tombstones and then merges adjacent tombstones from the
  same client into single nodes. It stays available as the manual entry point
  when auto-GC is suspended, and it is destructive with respect to
  `RestoreDocument` — take snapshots first.
- **"Compatibility testing" described only the Yjs fixture layer**, omitting
  the randomised layer under `testutil/fuzz/` entirely — including
  `TestFuzzConvergenceMoves`, the oracle that found the `YArray.Move`
  divergence fixed in v1.40.0. All four oracles are now listed with what each
  proves, which require node, and how to replay a failing seed.

Finally, `mobile`'s package doc understated its own bound surface: it named
only `*Doc` and `*Awareness`, omitting `*SyncClient` and `*Subscription`, and
said the package never exposes callbacks. It exposes three observer
*interfaces* (`DocObserver`, `AwarenessObserver`, `SyncStatusObserver`) —
the only callback form `gomobile bind` supports in that direction. The claim
now says what it meant (no Go **func values**) and points at the threading
rules each observer imposes.

## v1.48.0

**Who is affected:** anyone building a Go client — or, via `mobile.SyncClient`,
a native iOS/Android app — that needs a Yjs document synced to a
`provider/websocket`-compatible server. Nothing existing changes: this
release only adds packages.

### Added: `provider/client`, an embeddable offline-first sync client (#165)

Until now, ygo's networked sync story was server-only: `provider/websocket`
answers peers, but embedding a *client* that dials it meant hand-rolling the
WebSocket connection, the sync handshake, reconnect-with-backoff, and local
durability yourself. `provider/client` closes that gap — it was the largest
remaining hole in the library's own coverage, named in this project's
competitive review as the one thing a Go consumer still could not do without
writing the client themselves.

**The offline model, concretely — because "offline-first" gets read as
vaguer than it is.** There is no offline-op queue anywhere in this package,
and that's deliberate, not a missing feature. The y-protocol handshake
already is one: SyncStep1 is a peer's state vector ("here's what I have"),
SyncStep2 is the answer ("here's what you're missing"). An edit made while
disconnected just sits in the `*crdt.Doc` — Yjs updates are ordinary
document state — until the next connection's handshake runs, and that
handshake doesn't care how long the edit has been waiting. A client that
reconnects successfully converges with no replay mechanism required.

That leaves exactly one gap the protocol can't cover: the *process* itself
going away while still offline — killed, reaped, the device sleeps mid-edit.
Nothing about the sync protocol writes a `*crdt.Doc` to disk, so without a
local store, a restart during an offline stretch loses every edit made since
the last successful sync. `provider/client`'s local store
(`Options.Store`/`StorePath`, a CGo-free SQLite adapter by default) exists
for exactly that: every update — the caller's own edits **and** everything
ever received from the server — is persisted as it happens, and hydrated
back into a fresh `Doc` *before* the app can touch it or a dial is even
attempted (`client.New` → `client.Connect`). Call `New`, start editing
immediately, and get back everything from last time even with the server
unreachable or down — hydration never waits on the network.

**Reconnect and keepalive.** `Connect` never gives up on a connection
failure (except one case below); it reports it via `OnStatus` and retries
with jittered exponential backoff (`Options.MaxBackoff`, default 30s), reset
only when a handshake actually *completes* — not merely when a dial
succeeds, so a server that accepts and immediately drops a connection
doesn't turn into a half-second retry storm. A WebSocket ping every
`Options.PingInterval` (default 30s, matching `provider/websocket`'s own
default) plus a 2×-interval silence deadline converts a half-open
connection — the peer vanished without a clean close — into an ordinary
retryable error instead of a socket that blocks forever.

**Auth, and the one caveat worth reading before you wire it up.**
`Options.Token` sends ygo's Hocuspocus in-band auth token
(`provider/websocket`'s `OnTokenAuth` counterpart); a rejection is terminal
(`ErrAuthRejected`), not retried. But it is **not a confidentiality gate**:
ygo's own server pushes the room's full SyncStep1/SyncStep2/Awareness state
before it has read the client's token at all, so `Synced()` can close — with
real document content already in the `Doc` — on a connection whose token is
rejected moments later. If withholding content from an unauthenticated
caller matters, that has to happen at the HTTP boundary
(`provider/websocket.Server`'s `AuthFunc`/`Authorize`), not at this in-band
exchange.

**`Stats().Dropped` is durability-based, not connection-based** — this was
deliberately gotten exact, not just plausible: a document update backed by
a configured `Store` is never counted, because the store already has it and
the next hydrate+handshake (this client's own reconnect, or a brand-new
`Client` after a restart) still delivers it — that's a delay, not a loss.
A storeless document update, or any awareness (presence) update — Store or
no Store, since presence isn't document state and the handshake never
carries it — *is* counted. Alert on `Dropped` going non-zero with a `Store`
configured exactly as you would `RelayStats.Dropped` server-side.

`Client.Close` mirrors the durability-first / bounded-drain / then-teardown
discipline `Server.Shutdown` established for #202: store writes are already
durable by the time `Close` starts (they happen synchronously, on the
caller's own goroutine, not on a buffered worker), the sync loop is joined,
observers are unsubscribed, and whatever is still queued outbound is drained
and counted rather than silently discarded.

See [docs/CLIENT.md](docs/CLIENT.md) for the full design and
[examples/offline-client](examples/offline-client) for a runnable,
flag-driven demo.

### Added: `mobile.SyncClient`, the `gomobile` binding (#165)

`mobile/` has shipped a full on-device Yjs editor since v1.34.0 — text,
array, map mutation, observers, presence — but making it talk to a server
meant writing the dial/reconnect/persistence logic again on the platform
side, in Swift or Kotlin, by hand. `SyncClient` wraps `provider/client` in
the same gomobile-safe surface the rest of `mobile/` uses:
`NewSyncClient(url, dbPath, token)` returns a client whose `Doc()` is usable
immediately, and `Connect()` returns right away — the blocking sync loop
runs on its own goroutine, off the platform UI thread, with progress
delivered through a `SyncStatusObserver` instead of a return value.
`SyncedOnce()` gives platform code a poll-friendly boolean where
`client.Client.Synced()`'s channel can't cross the binding boundary. Every
behaviour above — the offline model, the auth caveat, `Stats`-style
accounting, reconnect/backoff — applies unchanged; this is a thin
translation layer over `provider/client`, not a second implementation. See
[mobile/README.md](mobile/README.md#self-syncing-syncclient).

No API changes to anything existing. Both additions are new exported
symbols in new packages, which is why this ships as a MINOR release under
this project's semver-by-API-surface convention even though nothing already
shipped changes behaviour.

### Fixed: a disconnect-triggered awareness removal could suppress a rejoining client's presence (#226)

**Who is affected:** anyone running `provider/websocket` with awareness
enabled — this is a **server-side behaviour change** affecting existing
deployments, not just new code from this release. Any room where clients
disconnect and quickly reconnect (a page refresh, a flaky connection, a
`provider/client` reconnect) was exposed.

**The bug.** When a peer disconnected, `peer.go`'s `encodeAwarenessRemoval`
synthesised that peer's removal at its current awareness clock **plus
one**. A client that reconnects and re-announces its presence calls
`Awareness.Heartbeat`, which *also* bumps by exactly one from that same base
clock — so a prompt reconnect computed the identical clock as the server's
removal. `Awareness.ApplyUpdate`'s equal-clock rule always resolves a tie in
favor of the null (removed) side over an active one, no matter which a
given peer receives first, so every other peer in the room could end up
believing the rejoining client had left — even though it was back and
correctly announcing itself. In the worst case (a half-open connection that
`AwarenessExpiry` exists to catch), the server could synthesise the removal
well after the client had already reconnected, at a clock *higher* than the
rejoin, which no client-side workaround could fully cover.

**The fix.** `encodeAwarenessRemoval` no longer bumps the clock: it encodes
the removal at exactly the clock the room's shared `Awareness` currently
holds for that client. The existing equal-clock rule already admits an
unbumped removal, and leaving it unbumped means any subsequent genuine
heartbeat from the rejoining client is strictly newer than the removal, so
the tie class this bug depended on no longer arises. This also brings ygo
in line with y-protocols' `removeAwarenessStates`, which bumps the clock
only when the removed client is the awareness instance's own local client —
never when synthesising a removal on another client's behalf, which is
exactly this function's case. `provider/client`'s existing double-heartbeat
margin on reconnect (added for #165) is unaffected and remains in place —
it now exists purely as defense-in-depth against third-party servers
(Hocuspocus, y-websocket, or any other implementation of this wire
protocol) that may still compute removal clocks the old way.

## v1.47.1

**Who is affected:** anyone building nested documents with the prelim
constructors (`NewMapPrelim`/`NewArrayPrelim`/`NewTextPrelim`, v1.43.0) —
specifically code that, by bug or by design, hands one detached handle to two
containers.

**The fix.** A shared type attaches once, but the staging entry points only
enforced that against *attached* handles and (since v1.46.0) duplicates on
the *same array*. Staging one handle onto two different containers — two
detached arrays, a detached array and a detached map, or two keys of one
detached map — succeeded at both calls, and the mistake only surfaced when
the second container attached: a panic from inside `flushPrelim` complaining
that `PushType` requires a detached type, pointing at a function the caller
may never have used, with no hint which container double-staged the handle.

`PushType`, `InsertType`, and `YMap.Set` now track where a detached handle is
staged and reject a spoken-for handle **at the call site**, naming the entry
point you actually called. The claim is released when the handle leaves its
container — overwriting the staged key, `YMap.Delete`, or a staged
`YArray.Delete` — so the legitimate "move it" flow (delete there, stage here)
works, and overwriting a staged key with the same handle remains the
documented no-op.

No API changes; misuse that previously failed late and confusingly now fails
immediately and precisely (#222).

## v1.47.0

### Added: `ygo-server` flags for periodic version capture and retention (#167)

**Who is affected:** anyone running the `ygo-server` binary who wants a version
history without writing one. The library is unchanged; this release only wires
existing capability to the command line.

**Two new flags.**

```
-version-interval duration   capture a version of each CHANGED room at most this often
-keep-snapshots int          retain this many auto-captured versions per room
```

Both default to off, so a default run behaves exactly as before.

`-version-interval 15m` captures at most one version per room per 15 minutes,
and only for rooms that actually changed — a quiet room is never re-versioned,
which is what keeps a history panel usable rather than full of identical
entries.

`-keep-snapshots 50` bounds the auto-captured versions. Retention is **per
label**, so it trims only the server's own `auto` versions and cannot evict a
snapshot your application named deliberately (say `before-migration`). That
guarantee is v1.45.0's label-scoped retention; without it this flag would have
been a footgun.

Setting `-keep-snapshots` without `-version-interval` warns at startup:
retention is applied at the moment a version is captured, so with nothing
capturing, the bound is never enforced.

**Also:** `-awareness-expiry` and `-max-awareness-clients` were missing from the
binary's documented flag list and are now included, with a test that keeps the
list from drifting again.

### Fixed: zero-size origin tokens alias in `WithTrackedOrigins` (#203)

**Who is affected:** anyone using `UndoManager` with `WithTrackedOrigins`,
and more broadly anyone minting transaction-origin tokens as pointers.

**The fix.** Tracked-origin matching is Go interface equality (`==`), and Go
satisfies every zero-size allocation from a single address
(`runtime.zerobase`) — so two origin tokens minted as `new(struct{})` compare
equal even though the code plainly intends two distinct identities. An
UndoManager tracking one such token silently captured the other's
transactions too: user B's edits landing on user A's undo stack, with no
error anywhere. This is the same aliasing that silently disabled relay
publishing inside `provider/websocket` for six releases (fixed in v1.42.0);
this occurrence sat on a public API where the library cannot fix the values
for you (#203).

**What changes for you.** `WithTrackedOrigins` now panics at construction
when given a pointer to a zero-size type, naming the offending type and the
fix. If you hit the panic, change your token type from `struct{}` to
something with size — the conventional spelling is:

```go
type originToken struct{ _ byte }
tok := &originToken{} // every allocation is now a distinct origin
```

Distinct named zero-size *value* types (`originA{}` vs `originB{}`) remain
legal and correct — interface equality compares the dynamic type first, so
they never alias each other. Ordinary comparable values (strings, ints) are
unaffected. The identity semantics are now documented on
`WithTrackedOrigins`, `Doc.Transact`, and `Doc.OnUpdate`.

No API surface changes; strictly a misuse guard plus documentation.

## v1.46.0

Two changes. `YArray.InsertType` completes the prelim constructor surface
from v1.43.0, and `Server.Shutdown` no longer silently discards queued
outbound relay updates (#202).

### Added

- **`YArray.InsertType(txn, index, type)`** places a detached shared type at
  any index; `PushType` could attach one only at the end. The gap mattered
  because the obvious workaround — `PushType` then `Move` — emits
  `ContentMove`, a ygo wire extension other implementations mis-parse,
  usually silently (#207), so mid-array placement of a nested type had no
  safe expression. Attached placement mirrors
  `Insert`: live-index semantics, splitting a plain-value run when the index
  falls inside it, and any unresolvable index anchoring at the tail. On a
  detached array the type splices into the staged content, and plain-value runs
  split around it when the array attaches. Two conformance fixtures pin the
  wire shape byte-identical to `yjs@13.6.30` — a nested type inserted between
  two attached cells, and an interior insert into a detached array's staged
  run — and a parity suite holds staged boundary behaviour identical to
  attached for interior, ends, beyond-the-end and negative indices. The
  rejection message for a shared type passed to `Insert`/`Push` as a plain
  value now points at `InsertType` first.

### Fixed: shutdown relay-tail loss (#202)

**Who is affected:** every clustered deployment — any server with a
`cluster.Relay` attached — plus authors of third-party `Relay`
implementations.

**The fix.** `Server.Shutdown` cancelled the relay context as its second act,
before closing peer connections and before the persistence drain. Peers kept
committing for the rest of shutdown — potentially seconds — into per-room
outbound lanes whose workers had already exited without draining, and nothing
joined those workers. Two consequences, both fixed (#202):

1. **Silent, uncounted tail loss.** Every update queued in that window was
   discarded with `RelayStats().Dropped` and `HardDrops` both reading zero,
   so an operator alerting on those counters concluded nothing was lost. On a
   hot room — never reloaded from persistence — the peer node never converged
   on those updates. `Shutdown` now drains each lane while publishing still
   works and cancels the relay context last; whatever it cannot deliver
   within your ctx budget is counted in `Dropped`. There is no longer any
   path where updates vanish while both counters read zero — v1.42.0's
   "`Dropped`/`HardDrops` should always be zero; alert on their presence"
   operator model now holds across `Shutdown` too, and the exception
   documented there is retired.

2. **`Publish` could outlive `Shutdown`.** Nothing joined the lane workers,
   so a `relay.Publish` call could still be in flight after `Shutdown`
   returned — unsafe for a relay that frees resources in `Close()`, despite
   the documented rule that the caller `Close()`s the relay once every
   attached server is done. `Shutdown` now joins the workers, bounded by its
   ctx.

**What changes for you.** Give `Shutdown` a real deadline: its ctx is now
also the delivery budget for the final outbound tail, and a `Shutdown` that
could not finish within it returns the ctx error with the undelivered backlog
counted in `Dropped`. `RelayStats.Dropped` is broader — it now also counts
payloads lost to a failed `relay.Publish` call at any time, not just pre-lane
discards — so a deployment that graphs it may see non-zero values it
previously missed; they were always losses, just invisible ones. Inbound
shutdown ordering is unchanged in effect: `Inject` has always refused with
`ErrServerShutdown` from the moment `Shutdown` begins, so cancelling the
relay context later cannot let remote changes mutate rooms.

**For `Relay` implementers:** the `Publish` contract now states explicitly
that it must return promptly once its ctx is cancelled — `Shutdown` relies on
this to unwedge a blocked `Publish` after your deadline. Both shipped relays
already conform.

## v1.45.0

**Who is affected:** anyone running `Server.AutoVersionEvery` together with
`LegacyAdapter.KeepSnapshots > 0` while also letting users name snapshots — and
anyone maintaining their own `SnapshotStore` implementation.

**The fix.** Snapshot retention kept the newest `KeepSnapshots` per room without
regard to how each snapshot was created, so auto-captured versions evicted ones
a user had deliberately named. A snapshot named `"before-migration"` vanished
once `KeepSnapshots` newer auto versions existed: at a 15-minute interval with
keep-50, about half a day of continuous editing, silently and with no way to
protect it. Auto versions are cheap, numerous and individually disposable, which
is the whole point of bounding them; a named snapshot is an explicit user act and
the thing they would most object to losing. Retention is now scoped to the label
class, so the two kinds bound themselves separately.

**What changes for you.** `KeepSnapshots` becomes a per-label bound rather than a
per-room one, so a room's total is now `distinct labels × KeepSnapshots` and a
deployment using varied labels will retain more than before. If you relied on it
as a hard per-room cap you no longer have one — deliberately, because capping the
total is what evicts named snapshots. If your application lets end users name
snapshots, that growth is user-driven: enumerate labels from `ListSnapshots` and
call the new `TrimSnapshots` per label if you need a ceiling.

**New:** `LegacyAdapter.TrimSnapshots(ctx, room, label) (int, error)` runs the
same retention on demand. Snapshots written straight through
`SnapshotStore.SaveSnapshot` were never trimmed — retention only ever ran from
`SaveVersion`, so with auto-versioning off `KeepSnapshots` did nothing at all —
and they still are not unless you call this. It returns how many it deleted, and
attempts every surplus snapshot even when one delete fails rather than stopping
at the first.

**If you implement `SnapshotStore`:** the conformance suite is stricter, and your
implementation may newly fail it. That is the intent. It used to pass the literal
`"room"` everywhere, so nothing checked a name needing escaping on the snapshot
path — and that path has more name-derived surface than the update path: the
per-room counter object embeds the room name, and IDs are often recovered by
parsing them back out of an object name. A room name carrying your delimiter
therefore corrupts ID handling silently rather than failing, and a wrong ID is
not cosmetic, since IDs address which state a user restores. This is not
hypothetical — we hit it downstream while implementing `SnapshotStore` on GCS,
where an id-parsing scheme that looked correct mapped some ids onto others.

The suite now runs its core round-trip under `"with/slash"`, `"with:colon"`,
`"with space"`, precomposed *and* decomposed Unicode, and `"../escape"`, and
checks cross-room isolation for name pairs that collide under naive encoding
(`a/b` vs `a:b`, `a/b` vs `a%2Fb`, `a b` vs `a+b`, NFC vs NFD). We verified the
suite against a deliberately-colliding store that rewrites awkward characters in
its storage key: the previous suite passed it clean, the current one fails it on
three of the four pairs. The in-tree memory, file, and sqlite backends pass
unchanged.

## v1.44.0

**Who is affected:** only callers who put non-UTF-8 bytes into a document —
a Go `string` holding an invalid UTF-8 byte sequence, passed to `YMap.Set`,
`YArray.Insert`/`Push`, `YText.Insert`/`ApplyDelta`/`InsertEmbed`/`Format`, a
root-type accessor, an XML node-name/attribute setter, or `WithGUID`. Most
callers are not doing this — Go string literals and anything read from JSON,
HTTP bodies, or ordinary text sources are valid UTF-8 already. If you build
strings from raw byte slices, non-UTF-8-safe truncation, or another encoding
without converting, you may be affected.

**What changes:** those calls now **panic**, naming the offending input, where
previously they succeeded and produced an update that encoded without
complaint but that neither ygo nor Yjs could decode — a room that silently
stopped converging and a stored update that could never be reloaded. A panic
on write is a large behavior change but it replaces silent, hard-to-diagnose
corruption with an immediate, attributable failure at the point the bad
string was introduced, instead of downstream at decode time (or never, if the
divergence went unnoticed).

**How to prepare:**
- **Pre-check** with `utf8.ValidString` (standard library `unicode/utf8`)
  before passing a string into any of the calls above, if you can't already
  guarantee the string is valid UTF-8.
- **Recover**, if you'd rather catch the panic at a call boundary than
  pre-check every string (e.g., wrapping a batch-import path that processes
  many documents and should skip/report a bad one rather than crash the
  whole batch).
- **Use `Encoder.WriteVarStringE`** if you're working at the encoding layer
  directly (not through the CRDT mutator API): it returns `ErrInvalidUTF8`
  instead of panicking, for callers encoding untrusted input themselves.

**The one place ygo repairs instead of rejecting:** the WebSocket provider's
auth reply path (`encodeAuthMessage` in `provider/websocket/peer.go`) coerces
an app-supplied diagnostic string — an `OnTokenAuth` hook's error text, or the
`"read-write"`/`"readonly"` scope label — with `strings.ToValidUTF8` rather
than panicking. That string runs on a live connection goroutine at a point
where crashing the goroutine over a malformed error message from the
application layer would be worse than the alternative: replacing invalid runs
with U+FFFD and keeping the connection and the diagnostic readable. Nowhere
else in this change coerces; this is the sole, deliberate exception, guarding
a live goroutine against an application's own string rather than a wire or
relay identifier.

**Performance:** encoding is slower, because `Encoder.WriteVarString` now runs
a `utf8.ValidString` pass over every string on every encode. The committed,
CI-gating benchmark, `BenchmarkEncodeStateAsUpdateV1`, measured **+7.45%**
(n=10, quiet machine). This benchmark's result is noticeably sensitive to
what else is running on the machine at the time — repeated n=10 runs have
landed anywhere from roughly flat to the high single digits depending on
background load — so +7.45% should be read as a representative order of
magnitude rather than a precise constant; treat it as "mid-single-digit to
high-single-digit percent," not a number good to two decimal places. That
benchmark is also a worst case rather than a typical one: `buildTextDoc(1000)`
performs 1000 one-character inserts, each in its own transaction, so the
encoded document is 1000 items each holding a one-byte string — maximum
validation call count, with no string length at all to amortize each call's
fixed overhead over. `BenchmarkEncodeStateAsUpdateV1_Bulk`, also committed,
encodes the same total byte count built as a single bulk insert instead of
1000 tiny ones — the shape most real documents actually have — and measured
**+2.86%** (n=10). Allocations are unchanged in both cases. `ApplyUpdateV1`
(decode), the heavier path at roughly 115µs, moves only about +1.2%, since
the decode side already validated UTF-8 before this release. This is not
rounded down to "negligible": it is a real, measured cost, worst on documents
built from many tiny string items.

**Why we're paying it:** most of this cost buys defence-in-depth rather than
closing a real gap. Every string in a document tree already passes either a
mutator boundary check (the new validation added in this release) or the
validating decoder (`ReadVarString` has always rejected invalid UTF-8 on the
read side). The encode-time check added here uniquely covers strings
assigned directly to exported struct fields that bypass the mutator API. For
`RelativePosition.Tname` this release adds a targeted check at
`EncodeRelativePosition`, so a caller building `RelativePosition{Tname: bad}`
by hand — there is no constructor to intercept it — gets a panic naming the
field rather than the encoder's generic one. `YXmlElement.NodeName` and
`ContentAttribute.Name` are the fields left relying on the generic
`Encoder.WriteVarString` backstop alone: both are exported and directly
assignable, bypassing `NewYXmlElement`/`NewContentAttribute`. We are
knowingly paying the encode-time cost so that none of these three paths can
silently produce an update no decoder will accept.

**This change deliberately reverses a documented decision.** Commit
`c3ba5ff` (2026-05-19, issue #77) added
`TestUnit_VarString_AsymmetricUTF8Contract`, codifying "write trusts, read
validates" — deliberately asymmetric, on the reasoning that adding write-side
validation would break callers passing pre-encoded data through the varstring
path. That asymmetry is now reversed: `WriteVarString` validates. The
reasoning that changed is this — a caller with genuinely pre-encoded binary
data was never using the varstring wire format correctly in the first place;
`WriteVarBytes` is the correct call for that, because a varstring is UTF-8 by
wire definition, not an arbitrary-bytes container. What such a caller
produces today, by routing binary through `WriteVarString`, is an update that
no decoder — ygo's own `ReadVarString`, or Yjs's — will accept. Validating on
write closes a contract that was already broken in practice; it does not
newly break a working pattern.

### Changed

- **Invalid UTF-8 is now rejected where it enters the document**, across
  `YMap`, `YArray`, `YText`, the XML types, `RelativePosition`, and
  `Doc.WithGUID`. See the upgrade impact above. (#209)
- **Room names must be valid UTF-8.** `internal/roomname.Valid` previously
  accepted invalid UTF-8, because ranging over a Go string yields
  `utf8.RuneError` for bad bytes rather than failing outright. Affects both
  the HTTP and WebSocket providers. (#209)

### Added

- `Encoder.WriteVarStringE` — the non-panicking, error-returning variant of
  `WriteVarString`, for callers who want to handle invalid UTF-8 rather than
  have it panic. (#209)

## v1.43.0

ygo could decode and materialise nested Y types but offered no way to construct
one: `abstractType` is unexported, `YArray.Insert` batches plain values into a
single `ContentAny` item, and `YMap.Get` returned `(nil, false)` for a key
holding a nested type despite it being visible through `ToJSON`. This release
adds the public surface — so a shape like a Jupyter notebook cell, a `Y.Map`
holding a `Y.Text`, can be built from outside the package — and makes detached
types behave the way the reference implementation does. No breaking API changes.

### Added

- **Public prelim constructors: `NewMapPrelim`, `NewTextPrelim`,
  `NewArrayPrelim`, and `YArray.PushType`.** Each returns a detached type that
  is inert until attached, at which point its content materialises with
  parent-first clocks — the ordering genuine Yjs produces and can decode.
  `PushType` gives a nested type its own item rather than batching it into a
  `ContentAny`, the same reason `YXmlFragment` exposes
  `InsertElement`/`InsertText`. This generalises to the core types what #147 and
  #170 established for `YXml`.

- **`YMap` and `YArray` stage their content while detached**, mirroring Yjs's
  `_prelimContent`. Mutations edit the staged content directly and the net
  result materialises once, when the container item integrates: a key set twice
  emits once, a key set then deleted emits not at all, and consecutive pushes
  coalesce into a single item. A detached build therefore emits the same structs
  Yjs emits rather than one per call. `YText` is unchanged — Yjs stages
  `Y.Text` as deferred operations (`_pending`), which the existing model already
  matches.

- **Detached reads answer from the staged content.** `Len`, `Get`, `Keys`,
  `Has`, `ToSlice`, `Entries`, `ForEach` and `ToJSON` now report what a detached
  `YMap` or `YArray` holds, recursively unwrapping staged nested types. This is
  for the core types what #170 did for detached XML nodes, rather than reversing
  that convention in a sibling API.

- **Conformance fixtures for prelim construction**
  (`testutil/gen_fixtures_prelim.js`). Yjs runs a scripted build with a pinned
  clientID and Go must replay the identical sequence and emit byte-identical V1
  bytes, in both directions, across eleven shapes — including the multi-call
  builds that distinguish staged content from replayed calls. Plus a fuzz target
  over nested prelim shapes.

### Changed

- **Shared types are rejected as plain values.** `YMap.Set` panics on an
  attached shared type, and `YArray.Insert`/`Push` panic on a shared type among
  `vals`, pointing at `PushType` instead. Previously these stored the type
  inside a `ContentAny`, which read back as an empty blob and then panicked the
  encoder at commit time — inside `Doc.Transact` when an `OnUpdate` hook is
  registered, which is every websocket deployment. The failure moves from a
  process-killing panic in the transaction machinery to a rejection at the call
  site.

### Fixed

- **`YMap.Get` returns nested types.** A key holding a `Y.Text`, `Y.Map` or
  `Y.Array` read back as `(nil, false)` because `Get` handled only `ContentDoc`
  and `ContentAny`, even though the type was fully materialised and reachable
  through `ToJSON`. It now mirrors `YArray.Get`.

- **`YArray.Move` on a detached array no longer emits `ContentMove`.** It
  reorders the staged content instead, so the attached result carries ordinary
  content that other implementations decode. Emitting the wire extension here
  was reachable through the prelim API and diverged silently: verified against
  pycrdt 0.13.1, the peer accepted the update without error and read the
  pre-move order while ygo read the moved one (#207).

## v1.42.0

Two contract changes for anyone with custom clustering code — nothing to do
here if you only use shipped components. **`cluster.Sink.Inject` may now be
called concurrently for distinct rooms** (same-room calls still stay
serialised and in publish order) — this is what a custom `Sink` must handle.
**`cluster.Relay.Publish` may now be called concurrently for distinct rooms,
and briefly twice for the SAME room** during a room's eviction/reload
handoff, with no per-room ordering guaranteed at all — this is what a custom
`Relay` must handle. `*websocket.Server` (the shipped `Sink`), `MemRelay`, and
`cluster/redis` (the shipped `Relay`s) are already safe for both; a
third-party `Sink` or `Relay` written against the old single-caller
assumption must confirm it is safe for concurrent use before upgrading.
Neither permission is a guarantee every relay exercises: `cluster/redis`
takes advantage of both, with a dedicated goroutine per room on each side,
so one slow room's `Inject`/`Publish` call can no longer stall delivery for
others (#187); `MemRelay`, the in-process reference relay, still delivers
every room from one goroutine per node and does not (yet) get that isolation
on either side.

Also fixed, and arguably the more consequential bug: a pre-existing defect,
shipped since v1.20.0 (the cluster relay's introduction), where `Server.Apply`
and the relay's echo-guard sentinel could both be satisfied from the same
address by Go's zero-size-allocation guarantee (`new(struct{})` twice), so the
two "distinct" origin markers compared equal. Two silent consequences: the
relay's echo guard mistook every `Apply`-driven write for its own echo and
dropped it before it ever reached the wire — any deployment calling
`Server.Apply` on a server with a relay attached has never actually
replicated those writes to other nodes — and separately, a concurrent
relay-injected update could bleed into the delta `Apply` returns to its own
caller. Fixed by giving each sentinel its own named, non-zero-size type.

The rest of the release is the performance/isolation half of the same
change set (#187): relay delivery — inbound in `cluster/redis`, outbound in
`provider/websocket` — used one shared queue for the whole node in each
direction, so one slow room's `Inject`/`Publish` call stalled delivery for
every other room. Each room now gets its own bounded lane and worker, so
that specific stall is gone in both directions. A saturated lane coalesces
its `KindSync` backlog (`crdt.MergeUpdatesV1`) instead of dropping it — a
saturated awareness slot instead replaces the queued blob with the newest one
(`AwarenessSuperseded`, not a drop, since awareness is idempotent heartbeat
state). That coalescing is not free, and not fully isolated either: on both
sides, once a room's backlog exceeds its cap, the merge runs synchronously,
on the goroutine that's doing the enqueueing — the Transact commit-path
goroutine outbound, `cluster/redis`'s single subscriber goroutine inbound.
Outbound this is a private cost to that one room's commit path (never a
block, just an occasional bounded merge). Inbound, because the subscriber
goroutine is shared across every room on the node, a wedged room's merge
attempt *can* still delay reading (and therefore delivering) other rooms'
messages for as long as the merge takes — bounded and amortized while merges
keep succeeding, unbounded while they keep failing (see #184 for the merge
cost itself). None of this changes what Redis pub/sub itself guarantees:
still at-most-once by Redis's own definition, with persistence healing a drop
only on the room's next reload, which a hot room never gets. What actually
changed is that a full lane can no longer arise from ordinary volume alone,
so a hard drop now signals a failing merge specifically, not exhausted
capacity — watch `Relay.Stats()` / `RelayStats()` as the health signal:
`Coalesced`/`AwarenessSuperseded`/inbound-only `RouterDrops` are routine,
alert on their rate; `HardDrops`/outbound-only `Dropped` should always be
zero, alert on presence.

One exception to that "should always be zero" rule: `Shutdown` cancels the
relay context before closing peer connections and before the persistence
drain, so peers can keep committing for the rest of shutdown — potentially
seconds — after outbound relay delivery has already stopped. Whatever is
still queued in a room's outbound lane at that point, or arrives afterward,
is discarded on `Shutdown` without incrementing `Dropped` or `HardDrops`, so
those counters reading zero does not mean nothing was lost across a
`Shutdown`. This is pre-existing behaviour, not new in this release — the
single shared outbound worker it replaces discarded the same way — but it is
newly *mis*-documented if left unstated, since this release is what
establishes `Dropped`/`HardDrops` as the "always zero, alert on presence"
signal. A fix (draining the outbound lanes, or reordering `relayCancel`
relative to connection-close/persistence-drain) is out of scope here — it
needs its own change, since reordering also delays inbound shutdown.

### Fixed

- **`Server.Apply` writes were silently never relayed to other nodes, since
  v1.20.0.** `Server.Apply` and `AttachRelay` each minted their origin
  sentinel with `new(struct{})`; Go's zero-size-allocation guarantee let the
  runtime satisfy both from the same `runtime.zerobase` address, so the two
  pointers compared equal even though they were meant to be distinct
  identities. The relay's echo guard misidentified every `Apply`-driven
  commit as a self-echo and dropped it before publish; separately, a
  concurrent relay-injected update could bleed into the delta `Apply` returns
  to its own caller. Fixed by giving each sentinel its own named, non-zero-
  size, unexported type.
- **Head-of-line blocking in relay delivery, both directions**
  ([#187](https://github.com/reearth/ygo/issues/187)). `cluster/redis`'s
  subscriber called `Sink.Inject` synchronously in its receive loop, so one
  slow room's `Inject` call stalled inbound delivery for every room on the
  node; `provider/websocket` had the same defect outbound, via one shared
  queue and worker for all rooms. Each room now gets its own bounded lane and
  worker in both directions, so a slow `Inject`/`Publish` call for one room no
  longer blocks any other room's delivery. `MemRelay` is not part of this fix
  — it still delivers every room from a single per-node goroutine.
- **Relay updates are coalesced instead of dropped under saturation.** A full
  lane merges its queued `KindSync` backlog via `crdt.MergeUpdatesV1` rather
  than dropping it (a full awareness slot instead replaces the queued blob,
  counted as `AwarenessSuperseded`, not a drop). The previous outbound drop
  was justified in-comment by "peers reconcile via sync step 1/2", which does
  not hold for a hot room — reconciliation needs a room reload, and a room
  with a connected client never reloads. Neither direction is merge-free:
  outbound, the commit path never blocks but does occasionally merge, on the
  caller's own goroutine; inbound, that same merge runs on `cluster/redis`'s
  single subscriber goroutine, shared across every room, so a wedged room's
  merge attempts can delay other rooms too (bounded/amortized while merges
  succeed, unbounded while they keep failing — see #184 for the merge cost
  itself). A hard drop remains possible on either side only when the merge
  keeps failing.

### Changed

- **`cluster.Sink.Inject` may now be called concurrently for distinct rooms.**
  Calls for the same room remain serialised and in publish order.
  `*websocket.Server` is already safe; third-party `Sink` implementations must
  confirm they are before relying on this. `cluster/redis` exercises the new
  permission; `MemRelay` does not yet.
- **`cluster.Relay.Publish` may now be called concurrently for distinct
  rooms, and two concurrent calls for the SAME room are possible.**
  `provider/websocket` drives `Publish` from one worker goroutine per room
  (not one per server), so distinct rooms overlap by design; across a room's
  eviction/reload handoff a predecessor lane's final drain can also briefly
  overlap with the successor lane's worker publishing for the same room
  name. Reviewed and accepted as benign — the `Relay` contract imposes no
  per-room ordering, `KindSync` blobs are commutative/idempotent, and stale
  awareness is dropped by the awareness clock gate — but a third-party
  `Relay` built on the old single-caller assumption must confirm it is safe
  for concurrent use, exactly as a custom `Sink` must. Both shipped relays
  already are: `MemRelay.Publish` snapshots its node list under its own
  mutex before sending; `cluster/redis`'s `Publish` takes no lock at all and
  uses atomics plus channels.
- `cluster/redis`'s package documentation states the at-most-once delivery
  reality explicitly, including that persistence heals a dropped update only
  on room reload and that idle residency (#183) lengthens that window rather
  than shortening it. It also corrects two overclaims the doc previously
  made: `Coalesced` non-zero is routine on any busy room (alert on its rate,
  not its presence — this was already stated correctly in `Stats`' own doc,
  just not in the package doc), and "one slow room never stalls delivery for
  another" is now scoped to the delivery work itself rather than the shared
  enqueue-time merge cost described above.
- `cluster.Relay`'s `RoomActivated`/`RoomDeactivated` contract now documents
  that implementers must tolerate a successor room activating a name before
  the predecessor's deactivate call for that name lands (both shipped relays
  already do, via reference-counting or no-op).

### Added

- `cluster/redis.Config.RoomQueueSize`, `cluster/redis.Relay.Stats()` (with
  `Coalesced`/`AwarenessSuperseded`/`HardDrops`/`RouterDrops`), and
  `websocket.Server.RelayStats()` (with `Coalesced`/`AwarenessSuperseded`/
  `HardDrops`/`Dropped`). `relayDropped` (now `RelayStats.Dropped`) was
  previously incremented and read nowhere, making outbound relay loss
  invisible; `RouterDrops` is new inbound instrumentation with no prior
  equivalent. Alert on `Coalesced`/`AwarenessSuperseded`/`RouterDrops` by
  rate (routine); alert on `HardDrops`/`Dropped` by presence (should always
  be zero). Monotonic for the life of the relay/server, but not guaranteed
  exact under a couple of documented, benign race windows (never an
  overcount, never a decrease).

## Install

```
go get github.com/reearth/ygo@v1.42.0
```

See [CHANGELOG.md](https://github.com/reearth/ygo/blob/main/CHANGELOG.md) for full details.

## v1.41.0

Three additions that together let an application build a real, bounded,
user-facing version history instead of hand-rolling one, plus a published
benchmark suite. Labelled snapshots can now be enumerated and individually
deleted, a store can report which rooms it holds, and the websocket server can
capture versions on its own on a throttled, change-driven cadence. All three are
optional extension interfaces, so no existing interface gained a method and
every third-party backend keeps compiling. Everything is off by default. No
breaking API changes.

### Added

- **`SnapshotStore`: enumerable, individually-deletable labelled snapshots.** The
  existing name-keyed `CaptureSnapshot`/`RestoreSnapshot` pair could be written
  and read by exact name but never enumerated, never individually deleted, and
  carried no metadata, so labelled snapshots were an unbounded, unreclaimable
  resource that only `Delete(room)` could clear. New interface:
  `SaveSnapshot`/`ListSnapshots`/`GetSnapshotState`/`DeleteSnapshot`, plus
  `SnapshotInfo{ID, Label, CreatedAt, Size}` and `SnapshotVersionedPersistence`.
  Snapshots are ID-keyed with non-unique labels, so repeated saves create distinct
  versions rather than overwriting. IDs are unique and monotonic within a room and
  never reused there, but are not globally unique. `ListSnapshots` is newest-first
  and never reads state blobs. The older name-keyed pair is unchanged and still
  supported, superseded for new code.

- **`RoomLister`: store-wide room enumeration.** `VersionedPersistence` could only
  be addressed one room at a time, so store-wide retention, cleanup, migration and
  reconciliation all needed an external index of room names with no way to detect
  drift against what was actually persisted. `ListRooms` reports every room
  holding at least one update or snapshot, so a snapshot-only room stays
  reclaimable, and returns the original room name rather than a backend's on-disk
  encoding.

- **Auto-versioning: `VersionableAdapter` + `Server.AutoVersionEvery`.** The
  server can now drive a version history itself. When the adapter implements
  `VersionableAdapter` and `AutoVersionEvery > 0`, it captures a labelled version
  (`AutoVersionLabel`, `"auto"`) at most once per interval per room **and only
  when the room actually changed**, plus one final version on room unload if it
  changed after the last one. A quiet room is never versioned. That pairing is the
  point: versioning per update is what makes a history panel unusable.
  `persistence.LegacyAdapter` implements it over `SnapshotStore` and gains
  `KeepSnapshots` to bound retained versions (0 = keep all, mirroring
  `KeepVersions`, which is the separate update-log axis). A store lacking
  `SnapshotStore` returns the new `ErrSnapshotsUnsupported` rather than silently
  discarding versions, so a misconfiguration is visible instead of appearing to
  work.

### Performance

- **`FilePersistence.ListSnapshots` no longer reads snapshot state blobs.** It
  read each record in full just to report metadata, making listing O(total
  snapshot bytes) and contradicting the `SnapshotStore` contract's own promise
  that listing stays cheap. It now reads only the 12-byte header plus the label
  and derives `Size` from the directory entry.

### Fixed

- **sqlite `Delete(room)` now also removes labelled snapshots.** The
  `snapshot_versions` rows for a room survived a room delete, contrary to the
  documented "removes all data for room" contract. The memory and file backends
  were already correct. Caught by the new conformance suite.

### Testing

- **Honest performance and scalability benchmark suite**
  ([#180](https://github.com/reearth/ygo/issues/180)): the full
  `dmonad/crdt-benchmarks` B1-B4 set plus cluster-relay, persistence and websocket
  scale benchmarks, a `benchmark` CI workflow, and `BENCHMARKS.md` publishing the
  results with their caveats rather than only the flattering numbers.

- Two new shared conformance suites, `RunSnapshotStoreConformance` and
  `RunRoomListerConformance`, run against all three backends so a third-party
  backend can self-verify the new contracts.

## Install

```
go get github.com/reearth/ygo@v1.41.0
```

See [CHANGELOG.md](https://github.com/reearth/ygo/blob/main/CHANGELOG.md) for full details.

## v1.40.0

Two convergence/lifecycle fixes plus new fuzz coverage. `YArray.Move` could
diverge across peers depending on merge order — a move that integrated
before its target item silently dropped its target claim; moves now defer
target arbitration until the target integrates, so all peers converge
regardless of order. On the websocket server, a room created for a
connection that fails before any peer registers (connection-limit denial or
WebSocket upgrade failure) is now reaped instead of leaking the room and its
persistence/awareness goroutines. No breaking API changes.

### Fixed

- **`YArray.Move` convergence across merge orders**
  ([#191](https://github.com/reearth/ygo/issues/191)): moves now defer
  target arbitration until the target item integrates, fixing a case where
  ascending-ClientID integration order caused peers to diverge.
- **Orphaned websocket rooms on early connection failure**
  ([#192](https://github.com/reearth/ygo/issues/192)): rooms are now reaped
  when a connection fails before any peer registers, instead of leaking the
  room and its background goroutines.

### Testing

- New Go-internal multi-peer move-convergence fuzzer sweep
  (`TestFuzzConvergenceMoves`, [#191](https://github.com/reearth/ygo/issues/191)).
  Moves are a ygo wire extension the yjs reference can't decode, so they're
  validated by internal convergence rather than the yjs cross-impl oracle.
- New yjs-interop guard tests for nested `Y.Map` (and `NaN`) values across
  V1/V2 round-trips ([#194](https://github.com/reearth/ygo/pull/194)),
  proving ygo preserves nested shared-type entries from genuine yjs bytes.

## v1.39.0

A minor release focused on performance and websocket-server room lifecycle.
`YText`/`YArray` positional access (`Get`/`Slice`, positional insert/delete,
`Format`, `ApplyDelta`) now runs through a Yjs-style bidirectional,
move-aware search-marker cache instead of the old forward-only position
cache — a purely internal change, no public API surface moved — cutting
100k-node positional operations by roughly two orders of magnitude. Along
the way, a real `YText.ApplyDelta` formatting bug was fixed: an `insert` op
with no attributes of its own no longer bleeds in a preceding retain's
formatting (Yjs/Quill-aligned); this is a **behaviour change** for code that
relied on the old bleed-through. On the websocket server, room load
(`LoadDoc`/decode/`OnLoadDocument`) no longer runs under the global
room-map lock, so concurrent connects to distinct rooms load in parallel
instead of serializing; and new `Server.RoomIdleTimeout` /
`Server.MaxResidentRooms` fields let a room stay warm in memory for a
bounded time (and bounded count) after its last peer leaves, so a quick
reconnect reuses the live doc instead of a full reload. No breaking API
changes; both new fields default to zero, which preserves prior-release
behaviour exactly.

### Performance

- **O(1) amortized positional access for `YText`/`YArray`**
  ([#181](https://github.com/reearth/ygo/issues/181)): a Yjs-style
  bidirectional, move-aware search-marker structure replaces the old
  forward-only position cache. Internal only — no public API change.
  Measured on a 100k-node document: random-position insert ~101× faster
  (632µs → 6.3µs), reverse insert ~916× faster (1.15ms → 1.26µs), random
  `Get` ~114× faster (481µs → 4.2µs).

### Fixed

- **`YText.ApplyDelta` format-bleed into a following insert**
  ([#181](https://github.com/reearth/ygo/issues/181)): an `insert` op with
  no `Attributes` of its own no longer inherits formatting from a preceding
  `{retain, attributes}` op, matching the Yjs/Quill rule. Behaviour change —
  see summary above. Also fixed: consecutive attribute-less inserts could
  integrate out of order.
- **Room load no longer serializes under the global room-map lock**
  ([#182](https://github.com/reearth/ygo/issues/182)): loading now runs
  off-lock behind a per-room `ready` barrier, so concurrent connects to
  distinct rooms load in parallel; a reentrant load (e.g. cluster relay
  `Inject`) waits on the same barrier instead of double-loading.

### Added

- **`Server.RoomIdleTimeout` and `Server.MaxResidentRooms`**
  ([#183](https://github.com/reearth/ygo/issues/183)): keep a room resident
  and warm for a bounded time after its last peer leaves (durable flush
  still happens immediately), with an LRU bound on how many idle rooms stay
  resident at once. Both default to zero, preserving the previous
  eager-evict behaviour.

## Install

```
go get github.com/reearth/ygo@v1.39.0
```

See [CHANGELOG.md](https://github.com/reearth/ygo/blob/main/CHANGELOG.md) for full details.

---

## v1.38.0

A minor, additive release adding two independent features. On the awareness
layer, a new `OnUpdate` event channel fires on every applied entry (including
heartbeats) alongside the content-only `OnChange`, plus a `Meta(clientID)`
accessor — matching Yjs `y-protocols`/yrs semantics. On the websocket provider,
opt-in Hocuspocus docName framing and an `OnTokenAuth` hook bring in-band token
authentication for the `@hocuspocus/provider` client ecosystem. No breaking
API changes, though `OnChange` is tightened (see Changed).

### Added

- **Awareness `OnUpdate` + `Meta(clientID)`**
  ([#105](https://github.com/reearth/ygo/issues/105)): `OnUpdate` fires on every
  applied awareness entry including heartbeats, distinct from the content-only
  `OnChange`. `Meta(clientID)` returns per-client `{Clock, LastUpdated}`,
  retained for tombstones to match the reference implementations.
- **Hocuspocus in-band token auth + docName framing**
  ([#104](https://github.com/reearth/ygo/issues/104)): opt-in
  `Server.HocuspocusFraming` reads/writes docName-prefixed frames for real
  `@hocuspocus/provider` interop; `Server.OnTokenAuth` validates the tag-2 Auth
  token and replies `Authenticated`/`PermissionDenied`, closing denied
  connections with WebSocket code `4401`. Composes with `AuthFunc`/`Authorize`;
  it is a handshake reply + optional read-only downgrade, not a
  document-confidentiality gate (use the HTTP-boundary auth for that).

### Changed

- **`OnChange` no longer fires on content-identical re-emits**
  ([#105](https://github.com/reearth/ygo/issues/105)): remote heartbeats (via
  `ApplyUpdate`) and local same-content `SetLocalState` now fire `OnUpdate`
  only. `Heartbeat()` now fires `OnUpdate` (previously silent). A reactivated
  client is classified `Updated` rather than `Added`, matching Yjs/yrs.

## v1.37.0

A minor release hardening the websocket server's coalesced persistence path.
It closes a durability gap where a room could be evicted before its pending
batch was flushed, and gives adapters an optional way to bound stored-version
growth. No breaking changes; the default behaviour of servers without a
`CompactableAdapter` is unchanged.

### Fixed

- **Lost edits on quick refresh with coalesced persistence**
  ([#175](https://github.com/reearth/ygo/issues/175)): the room-teardown paths
  (`handleDisconnect`, `CloseRoom`) now flush the pending coalesced batch
  durably — and await it — while the room is still discoverable, then re-check
  and evict. A peer that reconnects during the flush reuses the live
  in-memory document instead of reloading stale state from the backing store.

### Added

- **`CompactableAdapter` and `Server.CompactEvery`**
  ([#175](https://github.com/reearth/ygo/issues/175)): an optional
  `PersistenceAdapter` extension the server calls on room unload, and — when
  `CompactEvery > 0` — after every N persistence flushes, letting an adapter
  bound stored-version growth. `persistence.LegacyAdapter` implements it via a
  new `KeepVersions` field, forwarding to the existing
  `VersionedPersistence.Compact`.

## Install

```
go get github.com/reearth/ygo@v1.37.0
```

See [CHANGELOG.md](https://github.com/reearth/ygo/blob/main/CHANGELOG.md) for full details.

---

## v1.36.0

A minor release that changes the default persistence behaviour for the
websocket server: backing-store writes are now debounce-coalesced (2s window,
10s max wait) into a single merged `StoreUpdate` per burst, instead of one
write per committed transaction, cutting persistence latency and version
churn under load. This only affects servers with a `PersistenceAdapter`
configured (`NewServerWithPersistence`); plain `NewServer()` is unaffected.
Set `Server.PersistCoalesceWindow = -1` to opt back into the previous strict
per-update behaviour.

### Changed

- **Websocket persistence writes are coalesced by default (behaviour
  change)** ([#175](https://github.com/reearth/ygo/issues/175)): the
  per-room persistence worker debounces writes and merges each burst into a
  single `StoreUpdate` call rather than writing once per update
  (Hocuspocus parity). Only servers with a `PersistenceAdapter` configured
  are affected.

### Added

- **`Server.PersistCoalesceWindow` and `Server.PersistCoalesceMaxWait`**
  ([#175](https://github.com/reearth/ygo/issues/175)): tune or disable
  persistence coalescing. Defaults are 2s and 10s; a negative
  `PersistCoalesceWindow` (e.g. `-1`) disables coalescing and restores strict
  per-update writes.

## Install

```
go get github.com/reearth/ygo@v1.36.0
```

See [CHANGELOG.md](https://github.com/reearth/ygo/blob/main/CHANGELOG.md) for full details.

---

## v1.35.0

A minor release hardening the websocket broadcast path against slow peers. It
fixes head-of-line blocking in the writer and adds an opt-in in-place resync
policy so a transiently-slow peer recovers without reconnect churn. No breaking
changes; the default behaviour is unchanged.

### Fixed

- **Head-of-line blocking in the websocket broadcast writer**
  ([#172](https://github.com/reearth/ygo/issues/172)): the per-peer write mutex
  (`wmu`) was held across the blocking `conn.WriteMessage`, so a single slow or
  stalled peer could block broadcasts to every other peer for up to
  `writeTimeout`, and the queue-overflow branch could never fire while a write
  was in flight. The write path now holds `wmu` only to read the `closed` flag,
  then writes without it.

### Added

- **`SlowPeerResync` policy for graceful slow-peer recovery**
  ([#172](https://github.com/reearth/ygo/issues/172)): new
  `Server.SlowPeerPolicy`. `SlowPeerDisconnect` (default) closes a peer whose
  broadcast queue overflows; `SlowPeerResync` keeps the connection open, drops
  the stale delta, and sends a full-state resync once the queue drains, so the
  peer converges in place without a reconnect.

### Changed

- **Default `PeerWriteQueueSize` bumped 256 → 512**: more slack before a
  transiently-slow peer overflows (matching the yrs broadcast ring of 512);
  override via `Server.PeerWriteQueueSize`.

## Install

```
go get github.com/reearth/ygo@v1.35.0
```

See [CHANGELOG.md](https://github.com/reearth/ygo/blob/main/CHANGELOG.md) for full details.

---

## v1.34.0

A minor release bundling a full mobile on-device editor with an awareness
tombstone-reclamation fix. No breaking changes to the core library.

### Added

- **On-device editing for the mobile bindings**
  ([#118](https://github.com/reearth/ygo/issues/118)): `mobile.Doc` gains
  gomobile-safe mutators — `InsertText`, `InsertTextWithAttributes`, `DeleteText`,
  `FormatText`, `InsertArray`, `DeleteArray`, `SetMap`, `DeleteMapKey` — each
  validated and transaction-wrapped, returning an error (never panicking) on bad
  input. A Swift/Kotlin app is now a full editor, not just a viewer.

- **Push change-notifications for the mobile bindings**
  ([#119](https://github.com/reearth/ygo/issues/119)): `Doc.Observe` delivers the
  V1 update bytes plus a `local` flag after each committed transaction;
  `Awareness.Observe` delivers `{added,updated,removed}` client-id sets. Delivery
  is on a background goroutine; `Subscription.Close()` unsubscribes and all
  observers detach on `Doc`/`Awareness` `Close`.

- **`Awareness.PurgeTombstones(grace)` reclaims aged removal tombstones**
  ([#166](https://github.com/reearth/ygo/issues/166)): removal tombstones (kept so
  a client's clock can still encode removals and reject stale re-adds) were never
  reclaimed, so a high-churn room's entry count grew without bound against
  `SetMaxClients` and could eventually refuse new, legitimate clients.
  `PurgeTombstones(grace)` drops tombstones older than `grace`; `StartAutoExpiry`
  now runs it each tick as a second stage (`RemoveExpired(timeout)` then
  `PurgeTombstones(2*timeout)`).

### Changed

- **Idiomatic Yjs JSON from the mobile read accessors**
  ([#109](https://github.com/reearth/ygo/issues/109)): `Doc.GetTextJSON` now emits
  idiomatic single-op Yjs delta (`[{"insert":"hi","attributes":{...}}]`) and
  `Awareness.StatesJSON` emits `{"<clientID>": <state>}` without the internal
  clock. These reshape two mobile read accessors whose output was pre-stable
  (`GetTextJSON` was explicitly documented as unstable); no core-library change.

## Install

```
go get github.com/reearth/ygo@v1.34.0
```

See [CHANGELOG.md](https://github.com/reearth/ygo/blob/main/CHANGELOG.md) for full details.
