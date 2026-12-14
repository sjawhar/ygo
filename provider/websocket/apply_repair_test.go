package websocket_test

import (
	"context"
	"errors"
	"fmt"
	"net/http/httptest"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	gws "github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"

	"github.com/reearth/ygo/crdt"
	"github.com/reearth/ygo/encoding"
	ygws "github.com/reearth/ygo/provider/websocket"
	ygsync "github.com/reearth/ygo/sync"
)

// Tests for a room whose document repairs what an apply leaves
// (crdt.Doc.SetApplyRepair) or drops part of a frame's delete set
// (crdt.Doc.SetDeleteFilter), and for Server.RelayRewrittenApplies, which
// relays such a frame to every peer as the room's commit.

const repairRoot = "doc"

// repairBase is the update of a writer (client 1) whose fragment holds a list
// item: a paragraph, then a nested list.
func repairBase() []byte {
	w := crdt.New(crdt.WithClientID(1))
	frag := w.GetXmlFragment(repairRoot)
	w.Transact(func(tx *crdt.Transaction) {
		item := crdt.NewYXmlElement("listItem")
		frag.InsertElement(tx, 0, item)
		item.InsertElement(tx, 0, crdt.NewYXmlElement("paragraph"))
		item.InsertElement(tx, 1, crdt.NewYXmlElement("bulletList"))
	})
	return crdt.EncodeStateAsUpdateV1(w, nil)
}

// deleteLeadingParagraph deletes the paragraph of doc's list item and
// returns the update, which leaves the nested list the item's first child.
func deleteLeadingParagraph(doc *crdt.Doc) []byte {
	sv := doc.StateVector()
	doc.Transact(func(tx *crdt.Transaction) {
		tx.GetXmlFragment(repairRoot).Children()[0].(*crdt.YXmlElement).Delete(tx, 0, 1)
	})
	return crdt.EncodeStateAsUpdateV1(doc, sv)
}

// repairShape is the node name of each child of doc's list item, and the ID
// of the item that holds it.
func repairShape(t *testing.T, doc *crdt.Doc) (names []string, ids []crdt.ID) {
	t.Helper()
	frag := doc.GetXmlFragment(repairRoot)
	doc.View(func(v *crdt.ApplyView) {
		item := v.XMLChildren(frag)[0].(*crdt.YXmlElement)
		for _, child := range v.XMLChildren(item) {
			el := child.(*crdt.YXmlElement)
			id, ok := v.ItemID(el)
			require.True(t, ok, "a list item child has an item ID")
			names = append(names, el.NodeName)
			ids = append(ids, id)
		}
	})
	return names, ids
}

// repairLeadingParagraph inserts an empty paragraph at the start of each list
// item the apply changed whose first child is not a paragraph.
func repairLeadingParagraph(txn *crdt.Transaction, view *crdt.ApplyView) error {
	for _, changed := range view.ChangedTypes() {
		item, ok := changed.(*crdt.YXmlElement)
		if !ok || item.NodeName != "listItem" || view.Deleted(item) {
			continue
		}
		if children := view.XMLChildren(item); len(children) > 0 {
			if first, ok := children[0].(*crdt.YXmlElement); ok && first.NodeName == "paragraph" {
				continue
			}
		}
		item.InsertElement(txn, 0, crdt.NewYXmlElement("paragraph"))
	}
	return nil
}

// dropWriterOne is a delete filter that drops every deletion of client 1's
// items.
func dropWriterOne(_ any, _ *crdt.ApplyView, deletes *crdt.IDSet) *crdt.IDSet {
	drop := crdt.NewIDSet()
	for _, r := range deletes.Ranges(1) {
		drop.Add(1, r.Clock, r.Len)
	}
	return drop
}

// rewritingServer starts a Hocuspocus-framed server whose rooms' documents
// configure sets up as they load.
func rewritingServer(t *testing.T, integratedOnly, rewritten bool, configure func(*crdt.Doc)) (*ygws.Server, *httptest.Server) {
	t.Helper()
	return hocuspocusServer(t, func(s *ygws.Server) {
		s.RelayIntegratedOnly = integratedOnly
		s.RelayRewrittenApplies = rewritten
		s.OnLoadDocument = func(_ context.Context, _ string, d *crdt.Doc) error {
			configure(d)
			return nil
		}
	})
}

// twoPeers connects a sender (client 2) and a watcher (client 3) to the
// room, and has the sender write base there, which both then hold.
func twoPeers(t *testing.T, ts *httptest.Server, base []byte) (sender, watcher *gws.Conn, senderDoc, watcherDoc *crdt.Doc) {
	t.Helper()
	senderDoc, watcherDoc = crdt.New(crdt.WithClientID(2)), crdt.New(crdt.WithClientID(3))
	sender = hpDial(t, ts, "room", false, senderDoc)
	watcher = hpDial(t, ts, "room", false, watcherDoc)
	require.NoError(t, crdt.ApplyUpdateV1(senderDoc, base, nil))
	hpSend(t, sender, "room", tagSync, ygsync.EncodeUpdate(base))
	require.Equal(t, []uint64{1}, syncStatuses(t, sender, "room"))
	watcherSyncFrames(t, watcher, watcherDoc)
	return sender, watcher, senderDoc, watcherDoc
}

// Under RelayIntegratedOnly and RelayRewrittenApplies a frame the room's
// repair wrote in is relayed to every peer of the room, its sender included,
// as the room's commit. Each peer that applies it holds the repaired item,
// its nested list under the item ID its writer gave it.
func TestInteg_RelayRewrittenApplies_ARepairedFrameReachesEveryPeerAsTheCommit(t *testing.T) {
	srv, ts := rewritingServer(t, true, true, func(d *crdt.Doc) { d.SetApplyRepair(repairLeadingParagraph) })
	sender, watcher, senderDoc, watcherDoc := twoPeers(t, ts, repairBase())
	_, ids := repairShape(t, watcherDoc)
	nested := ids[1]

	hpSend(t, sender, "room", tagSync, ygsync.EncodeUpdate(deleteLeadingParagraph(senderDoc)))
	sent, statuses := updatesUntilPong(t, sender, "room")
	relayed, _ := updatesUntilPong(t, watcher, "room")
	require.Equal(t, []uint64{1}, statuses)
	require.Len(t, sent, 1, "the sender is sent the room's commit")
	require.Equal(t, sent, relayed, "every peer is sent the same commit")
	require.NoError(t, crdt.ApplyUpdateV1(senderDoc, sent[0], nil))
	require.NoError(t, crdt.ApplyUpdateV1(watcherDoc, relayed[0], nil))
	for name, doc := range map[string]*crdt.Doc{"sender": senderDoc, "watcher": watcherDoc, "room": srv.GetDoc("room")} {
		names, ids := repairShape(t, doc)
		require.Equal(t, []string{"paragraph", "bulletList"}, names, name)
		require.Equal(t, nested, ids[1], "%s: the nested list keeps its item ID", name)
	}
}

// Under RelayIntegratedOnly and RelayRewrittenApplies a frame whose delete
// set the room's filter narrowed is relayed to every peer, its sender
// included, as the room's commit, which holds none of the deletions the
// filter dropped; a frame the filter left nothing of is relayed to no peer.
func TestInteg_RelayRewrittenApplies_AFilteredFrameForwardsNoDroppedDeletion(t *testing.T) {
	srv, ts := rewritingServer(t, true, true, func(d *crdt.Doc) { d.SetDeleteFilter(dropWriterOne) })
	one, four := crdt.New(crdt.WithClientID(1)), crdt.New(crdt.WithClientID(4))
	one.Transact(func(tx *crdt.Transaction) { tx.GetText("t").Insert(tx, 0, "abc", nil) })
	four.Transact(func(tx *crdt.Transaction) { tx.GetText("u").Insert(tx, 0, "xyz", nil) })
	base, err := crdt.MergeUpdatesV1(crdt.EncodeStateAsUpdateV1(one, nil), crdt.EncodeStateAsUpdateV1(four, nil))
	require.NoError(t, err)
	sender, watcher, senderDoc, watcherDoc := twoPeers(t, ts, base)
	room := srv.GetDoc("room")
	texts := func(d *crdt.Doc) [2]string {
		return [2]string{d.GetText("t").ToString(), d.GetText("u").ToString()}
	}
	edit := func(fn func(tx *crdt.Transaction)) []byte {
		sv := senderDoc.StateVector()
		senderDoc.Transact(fn)
		return crdt.EncodeStateAsUpdateV1(senderDoc, sv)
	}

	hpSend(t, sender, "room", tagSync, ygsync.EncodeUpdate(edit(func(tx *crdt.Transaction) {
		tx.GetText("t").Delete(tx, 1, 1)
		tx.GetText("u").Delete(tx, 1, 1)
	})))
	sent, _ := updatesUntilPong(t, sender, "room")
	relayed, _ := updatesUntilPong(t, watcher, "room")
	require.Len(t, sent, 1, "the sender is sent the room's commit")
	require.Equal(t, sent, relayed, "every peer is sent the same commit")
	require.NoError(t, crdt.ApplyUpdateV1(watcherDoc, relayed[0], nil))
	require.Equal(t, [2]string{"abc", "xz"}, texts(room))
	require.Equal(t, [2]string{"abc", "xz"}, texts(watcherDoc), "the watcher holds no dropped deletion")

	hpSend(t, sender, "room", tagSync, ygsync.EncodeUpdate(edit(func(tx *crdt.Transaction) {
		tx.GetText("t").Delete(tx, 0, 1)
	})))
	sent, _ = updatesUntilPong(t, sender, "room")
	relayed, _ = updatesUntilPong(t, watcher, "room")
	require.Empty(t, sent, "a frame the filter left nothing of is relayed to nobody")
	require.Empty(t, relayed, "a frame the filter left nothing of is relayed to nobody")
	require.Equal(t, [2]string{"abc", "xz"}, texts(room))
}

// Under RelayRewrittenApplies a frame the repair wrote nothing in and the
// filter dropped nothing of is relayed as it is without the option, to the
// other peers only: the sync message as the sender sent it, or under
// RelayIntegratedOnly what its apply integrated.
func TestInteg_RelayRewrittenApplies_AnUntouchedFrameRelaysAsWithoutTheOption(t *testing.T) {
	writer := crdt.New(crdt.WithClientID(5))
	writer.Transact(func(tx *crdt.Transaction) { tx.GetText("t").Insert(tx, 0, "hello", nil) })
	writer.Transact(func(tx *crdt.Transaction) { tx.GetText("t").Delete(tx, 0, 1) })
	update := crdt.EncodeStateAsUpdateV1(writer, nil)
	for _, integratedOnly := range []bool{false, true} {
		t.Run(fmt.Sprintf("integrated-only=%t", integratedOnly), func(t *testing.T) {
			relays := make(map[bool][][]byte)
			for _, rewritten := range []bool{false, true} {
				_, ts := rewritingServer(t, integratedOnly, rewritten, func(d *crdt.Doc) {
					d.SetApplyRepair(repairLeadingParagraph)
					d.SetDeleteFilter(dropWriterOne)
				})
				sender := hpDial(t, ts, "room", false, crdt.New(crdt.WithClientID(2)))
				watcher := hpDial(t, ts, "room", false, crdt.New(crdt.WithClientID(3)))
				hpSend(t, sender, "room", tagSync, ygsync.EncodeUpdate(update))
				sent, statuses := updatesUntilPong(t, sender, "room")
				relayed, _ := updatesUntilPong(t, watcher, "room")
				require.Equal(t, []uint64{1}, statuses)
				require.Empty(t, sent, "rewritten=%t: the sender is sent nothing", rewritten)
				require.Len(t, relayed, 1)
				if !integratedOnly {
					require.Equal(t, update, relayed[0], "the watcher is sent the frame as sent")
				}
				relays[rewritten] = relayed
			}
			require.Equal(t, relays[false], relays[true])
		})
	}
}

// Without RelayRewrittenApplies, and with it but without RelayIntegratedOnly
// - also when AnswerParkedNotApplied has the room report what the apply
// rewrote - a frame the room's repair wrote in is relayed as before, to the
// other peers only: the sync message the sender sent, which carries what a
// frame parks for the other peers to park, or under RelayIntegratedOnly the
// room's commit.
func TestInteg_RelayRewrittenApplies_OffOrWithoutRelayIntegratedOnlyRelaysAsBefore(t *testing.T) {
	for _, tc := range []struct{ integratedOnly, rewritten, answerParked bool }{
		{false, false, false}, {false, true, false}, {false, true, true}, {true, false, false},
	} {
		t.Run(fmt.Sprintf("integrated-only=%t/rewritten=%t/answer-parked=%t", tc.integratedOnly, tc.rewritten, tc.answerParked), func(t *testing.T) {
			srv, ts := rewritingServer(t, tc.integratedOnly, tc.rewritten, func(d *crdt.Doc) { d.SetApplyRepair(repairLeadingParagraph) })
			srv.AnswerParkedNotApplied = tc.answerParked
			sender, watcher, senderDoc, watcherDoc := twoPeers(t, ts, repairBase())

			deletion := deleteLeadingParagraph(senderDoc)
			hpSend(t, sender, "room", tagSync, ygsync.EncodeUpdate(deletion))
			sent, _ := updatesUntilPong(t, sender, "room")
			relayed, _ := updatesUntilPong(t, watcher, "room")
			require.Empty(t, sent, "the sender is sent nothing")
			require.Len(t, relayed, 1)
			roomNames, _ := repairShape(t, srv.GetDoc("room"))
			require.Equal(t, []string{"paragraph", "bulletList"}, roomNames)
			require.NoError(t, crdt.ApplyUpdateV1(watcherDoc, relayed[0], nil))
			names, _ := repairShape(t, watcherDoc)
			if tc.integratedOnly {
				require.Equal(t, []string{"paragraph", "bulletList"}, names, "the watcher is sent the commit")
			} else {
				require.Equal(t, deletion, relayed[0], "the watcher is sent the frame as sent")
				require.Equal(t, []string{"bulletList"}, names)
			}
		})
	}
}

// Under RelayIntegratedOnly and RelayRewrittenApplies a frame whose repair
// fails on a room that does not judge it stood without the repair's
// writes, and is relayed as an apply that failed partway: what it
// integrated, to the other peers only, and answered 0.
func TestInteg_RelayRewrittenApplies_AFrameWhoseRepairFailsRelaysWhatStood(t *testing.T) {
	srv, ts := rewritingServer(t, true, true, func(d *crdt.Doc) {
		d.SetApplyRepair(func(txn *crdt.Transaction, v *crdt.ApplyView) error {
			for _, changed := range v.ChangedTypes() {
				if item, ok := changed.(*crdt.YXmlElement); ok && item.NodeName == "listItem" && len(v.XMLChildren(item)) == 1 {
					item.InsertElement(txn, 0, crdt.NewYXmlElement("paragraph"))
					return errors.New("the test's repair fails after its write")
				}
			}
			return nil
		})
	})
	sender, watcher, senderDoc, watcherDoc := twoPeers(t, ts, repairBase())

	hpSend(t, sender, "room", tagSync, ygsync.EncodeUpdate(deleteLeadingParagraph(senderDoc)))
	sent, statuses := updatesUntilPong(t, sender, "room")
	relayed, _ := updatesUntilPong(t, watcher, "room")
	require.Equal(t, []uint64{0}, statuses, "an apply whose repair failed is answered as one that failed")
	require.Empty(t, sent, "the sender is sent nothing")
	require.Len(t, relayed, 1)
	require.NoError(t, crdt.ApplyUpdateV1(watcherDoc, relayed[0], nil))
	for name, doc := range map[string]*crdt.Doc{"watcher": watcherDoc, "room": srv.GetDoc("room")} {
		names, _ := repairShape(t, doc)
		require.Equal(t, []string{"bulletList"}, names, "%s holds the deletion without the repair's paragraph", name)
	}
}

// A repair runs in the room's apply of the server's own write under
// Server.Apply, as a server publishes a write it has stored: the update the
// write's commit hands OnUpdate and the room's update log carry it, so a
// BroadcastUpdate of that update gives every peer the repaired item.
func TestInteg_Apply_TheServersOwnWriteCommitsItsRepair(t *testing.T) {
	srv, ts := rewritingServer(t, false, false, func(d *crdt.Doc) { d.SetApplyRepair(repairLeadingParagraph) })
	base := repairBase()
	watcherDoc := crdt.New(crdt.WithClientID(3))
	watcher := hpDial(t, ts, "room", false, watcherDoc)
	require.NoError(t, crdt.ApplyUpdateV1(watcherDoc, base, nil))
	hpSend(t, watcher, "room", tagSync, ygsync.EncodeUpdate(base))
	require.Equal(t, []uint64{1}, syncStatuses(t, watcher, "room"))
	_, ids := repairShape(t, watcherDoc)
	nested := ids[1]
	writer := crdt.New(crdt.WithClientID(2))
	require.NoError(t, crdt.ApplyUpdateV1(writer, base, nil))
	deletion := deleteLeadingParagraph(writer)

	log := srv.GetDoc("room").OpenUpdateLog()
	defer log.Close()
	origin := &struct{ name string }{"live write"}
	var committed []byte
	err := srv.Apply(context.Background(), "room", func(doc *crdt.Doc, _ func(func(*crdt.Transaction))) {
		unsubscribe := doc.OnUpdate(func(u []byte, o any) {
			if o == origin {
				committed = append([]byte(nil), u...)
			}
		})
		defer unsubscribe()
		require.NoError(t, crdt.ApplyUpdateV1(doc, deletion, origin))
	})
	require.ErrorIs(t, err, ygws.ErrNoChanges)
	_, rows := log.Drain()
	require.Len(t, rows, 1)
	require.Equal(t, committed, rows[0].Update)

	require.NoError(t, srv.BroadcastUpdate(context.Background(), "room", committed))
	relayed, _ := updatesUntilPong(t, watcher, "room")
	require.Len(t, relayed, 1)
	require.NoError(t, crdt.ApplyUpdateV1(watcherDoc, relayed[0], nil))
	names, ids := repairShape(t, watcherDoc)
	require.Equal(t, []string{"paragraph", "bulletList"}, names)
	require.Equal(t, nested, ids[1], "the nested list keeps its item ID")
}

// onceStoredServer starts a server whose stores wait for gate, under
// RelayIntegratedOnly, RelayRewrittenApplies, AnswerOnceStored and
// RelayRewrittenOnceStored, and whose rooms' documents configure sets up as
// they load. adjust, when not nil, changes the server's options after.
func onceStoredServer(t *testing.T, adapter ygws.PersistenceAdapter, gate *gatedStore, configure func(*crdt.Doc), adjust func(*ygws.Server)) (*ygws.Server, *httptest.Server) {
	t.Helper()
	return storeServer(t, adapter, gate, func(s *ygws.Server) {
		s.RelayIntegratedOnly, s.RelayRewrittenApplies = true, true
		s.AnswerOnceStored, s.RelayRewrittenOnceStored = true, true
		s.OnLoadDocument = func(_ context.Context, _ string, d *crdt.Doc) error {
			configure(d)
			return nil
		}
		if adjust != nil {
			adjust(s)
		}
	})
}

// storedPeers is twoPeers on a server whose stores wait for gate: the
// store of base's commit is released as stored.
func storedPeers(t *testing.T, ts *httptest.Server, gate *gatedStore, base []byte) (sender, watcher *gws.Conn, senderDoc, watcherDoc *crdt.Doc) {
	t.Helper()
	senderDoc, watcherDoc = crdt.New(crdt.WithClientID(2)), crdt.New(crdt.WithClientID(3))
	sender = hpDial(t, ts, "room", false, senderDoc)
	watcher = hpDial(t, ts, "room", false, watcherDoc)
	require.NoError(t, crdt.ApplyUpdateV1(senderDoc, base, nil))
	hpSend(t, sender, "room", tagSync, ygsync.EncodeUpdate(base))
	gate.waitStore(t)
	gate.release <- storeVerdict{stored: true}
	require.Equal(t, []uint64{1}, statusesFor(t, sender, 1))
	require.NotEmpty(t, relayWithin(t, watcher, watcherDoc, 5*time.Second))
	return sender, watcher, senderDoc, watcherDoc
}

// sentEvents reads conn's frames until n SyncStatus frames have arrived or
// the connection closes. It returns, in the order they arrived, each sync
// Update frame as "update" and each SyncStatus as "status:<flag>", the
// updates, and the close's code, 0 when the connection stayed open.
func sentEvents(t *testing.T, conn *gws.Conn, n int) (events []string, updates [][]byte, closeCode int) {
	t.Helper()
	for statuses := 0; statuses < n; {
		tag, body, err := hpRead(conn, "room", 5*time.Second)
		if err != nil {
			var closed *gws.CloseError
			require.ErrorAs(t, err, &closed, "the connection ends with a close frame")
			return events, updates, closed.Code
		}
		switch tag {
		case tagSyncStatus:
			flag, err := encoding.NewDecoder(body).ReadVarUint()
			require.NoError(t, err)
			events = append(events, "status:"+strconv.FormatUint(flag, 10))
			statuses++
		case tagSync:
			kind, update, err := ygsync.ReadSyncMessage(body)
			require.NoError(t, err)
			if kind == ygsync.MsgUpdate {
				events, updates = append(events, "update"), append(updates, update)
			}
		}
	}
	return events, updates, 0
}

func repairOnLoad(d *crdt.Doc) { d.SetApplyRepair(repairLeadingParagraph) }

// Under RelayRewrittenOnceStored a frame the room's repair wrote in is
// relayed once the room's persistence reports its commit stored, to every
// peer, the sender included, which is sent the commit before its answer.
// Until then no peer is sent any of it. A coalesced write reports each
// commit of its batch, so it releases the relay the same way.
func TestInteg_RelayRewrittenOnceStored_ARepairedFrameIsRelayedOnceStored(t *testing.T) {
	for name, window := range map[string]time.Duration{"a store per commit": -1, "coalesced": 20 * time.Millisecond} {
		t.Run(name, func(t *testing.T) {
			gate := newGatedStore()
			srv, ts := onceStoredServer(t, storedGate{gate}, gate, repairOnLoad, func(s *ygws.Server) { s.PersistCoalesceWindow = window })
			sender, watcher, senderDoc, watcherDoc := storedPeers(t, ts, gate, repairBase())
			_, ids := repairShape(t, watcherDoc)

			hpSend(t, sender, "room", tagSync, ygsync.EncodeUpdate(deleteLeadingParagraph(senderDoc)))
			gate.waitStore(t)
			require.Empty(t, relayWithin(t, watcher, watcherDoc, 300*time.Millisecond), "no peer is sent the commit before its store is reported")
			sent, statuses := updatesUntilPong(t, sender, "room")
			require.Empty(t, sent, "nor is the sender")
			require.Empty(t, statuses)

			gate.release <- storeVerdict{stored: true}
			events, updates, _ := sentEvents(t, sender, 1)
			require.Equal(t, []string{"update", "status:1"}, events, "the sender is sent the commit, then its answer")
			require.NoError(t, crdt.ApplyUpdateV1(senderDoc, updates[0], nil))
			require.NotEmpty(t, relayWithin(t, watcher, watcherDoc, 5*time.Second))
			for name, doc := range map[string]*crdt.Doc{"sender": senderDoc, "watcher": watcherDoc, "room": srv.GetDoc("room")} {
				names, got := repairShape(t, doc)
				require.Equal(t, []string{"paragraph", "bulletList"}, names, name)
				require.Equal(t, ids[1], got[1], "%s: the nested list keeps its item ID", name)
			}
		})
	}
}

// syncContent reads conn's frames on a goroutine of its own and hands on the
// body of each sync frame that carries content - an Update, or a SyncStep2,
// as a state answer sends its structs in Updates and ends with a SyncStep2
// (ygsync.EncodeSyncStep2Split) - and, as nil, each Pong. So a test can tell
// that none came within a bound and then read the ones that come later,
// which a read that timed out on conn itself could not.
func syncContent(t *testing.T, conn *gws.Conn) <-chan []byte {
	t.Helper()
	frames := make(chan []byte, 16)
	go func() {
		defer close(frames)
		for {
			tag, body, err := hpRead(conn, "room", 10*time.Second)
			if err != nil {
				return
			}
			if tag == tagPong {
				frames <- nil
			} else if kind, _, err := ygsync.ReadSyncMessage(body); tag == tagSync && err == nil && kind != ygsync.MsgSyncStep1 {
				frames <- body
			}
		}
	}()
	return frames
}

// Under RelayRewrittenOnceStored a peer that joins while a rewritten commit
// waits for its store is answered its SyncStep1 once the store is reported,
// and not before: it is sent no repair before the store holds it. Once the
// store failed it is answered as the room then stands.
func TestInteg_RelayRewrittenOnceStored_AJoinerIsAnsweredOnceTheStoreIsReported(t *testing.T) {
	for name, verdict := range map[string]storeVerdict{"stored": {stored: true}, "not stored": {stored: false}} {
		t.Run(name, func(t *testing.T) {
			gate := newGatedStore()
			_, ts := onceStoredServer(t, storedGate{gate}, gate, repairOnLoad, nil)
			sender, _, senderDoc, _ := storedPeers(t, ts, gate, repairBase())

			hpSend(t, sender, "room", tagSync, ygsync.EncodeUpdate(deleteLeadingParagraph(senderDoc)))
			gate.waitStore(t)
			joinerDoc := crdt.New(crdt.WithClientID(4))
			joiner := dialReadOnly(t, ts, "room", false)
			frames := syncContent(t, joiner)
			hpSend(t, joiner, "room", tagSync, ygsync.EncodeSyncStep1(joinerDoc))
			select {
			case <-frames:
				t.Fatal("the joiner is sent the room's state while a rewritten commit waits for its store")
			case <-time.After(300 * time.Millisecond):
			}

			gate.release <- verdict
			// The read loop answers the Ping once it has answered the
			// SyncStep1 before it, with every frame of the room's state.
			hpSend(t, joiner, "room", tagPing, nil)
			answered := 0
			for done := false; !done; {
				select {
				case frame, ok := <-frames:
					require.True(t, ok, "the joiner's connection ended unanswered")
					if frame == nil {
						done = true
						break
					}
					_, err := ygsync.ApplySyncMessage(joinerDoc, frame, nil)
					require.NoError(t, err)
					answered++
				case <-time.After(5 * time.Second):
					t.Fatal("the joiner is not answered once the store is reported")
				}
			}
			require.NotZero(t, answered, "the joiner is sent the room's state")
			names, _ := repairShape(t, joinerDoc)
			require.Equal(t, []string{"paragraph", "bulletList"}, names, "the joiner holds the room's list item, repaired")
		})
	}
}

// Under RelayRewrittenOnceStored the relay waits for the store of the
// frame's own commit, not of a later commit made under the peer's origin:
// here a hook commits again after the apply, the apply's commit is not
// stored and the hook's is, and no peer is sent the repair.
func TestInteg_RelayRewrittenOnceStored_ALaterCommitUnderThePeersOriginDoesNotReleaseIt(t *testing.T) {
	gate := newGatedStore()
	var commitAgain atomic.Bool
	_, ts := onceStoredServer(t, storedGate{gate}, gate, func(d *crdt.Doc) {
		d.GetMap("hook")
		d.SetApplyRepair(repairLeadingParagraph)
	}, func(s *ygws.Server) {
		s.OnPeerUpdate = func(info ygws.PeerUpdateInfo, apply func() error) error {
			if err := apply(); err != nil || !commitAgain.Load() {
				return err
			}
			info.Doc.Transact(func(tx *crdt.Transaction) { tx.GetMap("hook").Set(tx, "seen", true) }, info.Origin)
			return nil
		}
	})
	sender, watcher, senderDoc, watcherDoc := storedPeers(t, ts, gate, repairBase())
	_, before := repairShape(t, watcherDoc)

	commitAgain.Store(true)
	hpSend(t, sender, "room", tagSync, ygsync.EncodeUpdate(deleteLeadingParagraph(senderDoc)))
	gate.waitStore(t)
	gate.release <- storeVerdict{stored: false}
	gate.waitStore(t)
	gate.release <- storeVerdict{stored: true}
	events, _, _ := sentEvents(t, sender, 1)
	require.Equal(t, []string{"status:0"}, events, "the sender is sent no commit")
	require.Empty(t, relayWithin(t, watcher, watcherDoc, 300*time.Millisecond), "nor is any other peer")
	_, after := repairShape(t, watcherDoc)
	require.Equal(t, before, after)
}

// Under RelayRewrittenOnceStored a frame the room's repair wrote in whose
// commit was not stored - the adapter's call failed, or it says it did not
// store it - is relayed to no peer, and its sender is answered 0, while the
// room holds the repair.
func TestInteg_RelayRewrittenOnceStored_ACommitNotStoredIsRelayedToNoPeer(t *testing.T) {
	for name, tc := range map[string]struct {
		adapter func(*gatedStore) ygws.PersistenceAdapter
		verdict storeVerdict
	}{
		"the store fails": {
			adapter: func(g *gatedStore) ygws.PersistenceAdapter { return g },
			verdict: storeVerdict{err: errors.New("disk full")},
		},
		"the adapter says it did not store it": {
			adapter: func(g *gatedStore) ygws.PersistenceAdapter { return storedGate{g} },
			verdict: storeVerdict{stored: false},
		},
	} {
		t.Run(name, func(t *testing.T) {
			gate := newGatedStore()
			srv, ts := onceStoredServer(t, tc.adapter(gate), gate, repairOnLoad, nil)
			sender, watcher, senderDoc, watcherDoc := storedPeers(t, ts, gate, repairBase())
			_, before := repairShape(t, watcherDoc)

			hpSend(t, sender, "room", tagSync, ygsync.EncodeUpdate(deleteLeadingParagraph(senderDoc)))
			gate.waitStore(t)
			gate.release <- tc.verdict
			events, _, _ := sentEvents(t, sender, 1)
			require.Equal(t, []string{"status:0"}, events, "the sender is answered 0 and sent no commit")
			require.Empty(t, relayWithin(t, watcher, watcherDoc, 300*time.Millisecond), "no peer is sent the commit")
			_, after := repairShape(t, watcherDoc)
			require.Equal(t, before, after, "the watcher holds the list item as before the frame")
			names, _ := repairShape(t, srv.GetDoc("room"))
			require.Equal(t, []string{"paragraph", "bulletList"}, names, "the room holds the repair")
		})
	}
}

// Under RelayRewrittenOnceStored only a rewritten commit waits for its
// store: a later frame of the same sender, which the room did not rewrite,
// is relayed as soon as the room applies it, ahead of the commit that
// waits, and the sender's answers keep the order of its frames.
func TestInteg_RelayRewrittenOnceStored_ALaterFrameIsRelayedWhileACommitWaits(t *testing.T) {
	gate := newGatedStore()
	srv, ts := onceStoredServer(t, storedGate{gate}, gate, repairOnLoad, nil)
	sender, watcher, senderDoc, watcherDoc := storedPeers(t, ts, gate, repairBase())
	_, before := repairShape(t, watcherDoc)

	hpSend(t, sender, "room", tagSync, ygsync.EncodeUpdate(deleteLeadingParagraph(senderDoc)))
	gate.waitStore(t)
	hpSend(t, sender, "room", tagSync, ygsync.EncodeUpdate(textUpdate(senderDoc, "x")))
	require.NotEmpty(t, relayWithin(t, watcher, watcherDoc, 5*time.Second), "the later frame is relayed while the first waits")
	_, waiting := repairShape(t, watcherDoc)
	require.Equal(t, "x", watcherDoc.GetText("t").ToString())
	require.Equal(t, before, waiting, "the watcher has none of the commit that waits")

	gate.release <- storeVerdict{stored: true}
	events, _, _ := sentEvents(t, sender, 1)
	require.Equal(t, []string{"update", "status:1"}, events, "the waiting commit, then the first frame's answer")
	gate.waitStore(t)
	gate.release <- storeVerdict{stored: true}
	events, _, _ = sentEvents(t, sender, 1)
	require.Equal(t, []string{"status:1"}, events, "then the later frame's answer")
	require.NotEmpty(t, relayWithin(t, watcher, watcherDoc, 5*time.Second))
	room := srv.GetDoc("room")
	watcherNames, watcherIDs := repairShape(t, watcherDoc)
	roomNames, roomIDs := repairShape(t, room)
	require.Equal(t, roomNames, watcherNames)
	require.Equal(t, roomIDs, watcherIDs)
	require.Equal(t, room.GetText("t").ToString(), watcherDoc.GetText("t").ToString())
}

// Without RelayRewrittenOnceStored, or without AnswerOnceStored, which it
// needs, a frame the room's repair wrote in is relayed to every peer as soon
// as the room applies it, before its store is reported, as under
// RelayRewrittenApplies alone.
func TestInteg_RelayRewrittenOnceStored_OffRelaysAtOnce(t *testing.T) {
	for name, adjust := range map[string]func(*ygws.Server){
		"off":                      func(s *ygws.Server) { s.RelayRewrittenOnceStored = false },
		"without AnswerOnceStored": func(s *ygws.Server) { s.AnswerOnceStored = false },
	} {
		t.Run(name, func(t *testing.T) {
			gate := newGatedStore()
			_, ts := onceStoredServer(t, storedGate{gate}, gate, repairOnLoad, adjust)
			sender, watcher, senderDoc, watcherDoc := storedPeers(t, ts, gate, repairBase())
			_, before := repairShape(t, watcherDoc)

			hpSend(t, sender, "room", tagSync, ygsync.EncodeUpdate(deleteLeadingParagraph(senderDoc)))
			gate.waitStore(t)
			require.NotEmpty(t, relayWithin(t, watcher, watcherDoc, 5*time.Second), "the commit is relayed before its store")
			names, ids := repairShape(t, watcherDoc)
			require.Equal(t, []string{"paragraph", "bulletList"}, names)
			require.NotEqual(t, before[0], ids[0], "the watcher holds the repair's paragraph")
			sent, _ := updatesUntilPong(t, sender, "room")
			require.Len(t, sent, 1, "the sender is sent the commit too")
			gate.release <- storeVerdict{stored: true}
		})
	}
}

// Under RelayRewrittenOnceStored the sender of a frame the room's repair
// wrote in is sent the commit, then its answer, then the close of a
// ClosePeer called while the commit's store ran.
func TestInteg_RelayRewrittenOnceStored_TheCommitThenTheAnswerThenAClosePeer(t *testing.T) {
	gate := newGatedStore()
	origins := make(chan any, 2)
	srv, ts := onceStoredServer(t, storedGate{gate}, gate, repairOnLoad, func(s *ygws.Server) {
		s.OnPeerUpdate = func(info ygws.PeerUpdateInfo, apply func() error) error {
			origins <- info.Origin
			return apply()
		}
	})
	sender, _, senderDoc, _ := storedPeers(t, ts, gate, repairBase())
	<-origins

	hpSend(t, sender, "room", tagSync, ygsync.EncodeUpdate(deleteLeadingParagraph(senderDoc)))
	gate.waitStore(t)
	require.True(t, srv.ClosePeer(<-origins, 4503, "busy"))
	gate.release <- storeVerdict{stored: true}
	events, _, code := sentEvents(t, sender, 2)
	require.Equal(t, []string{"update", "status:1"}, events)
	require.Equal(t, 4503, code)
}

// markLandings is a repair that records in map "m", once, that a guarded
// landing landed.
func markLandings(txn *crdt.Transaction, v *crdt.ApplyView) error {
	if _, ok := txn.Origin.(*crdt.GuardedLanding); !ok {
		return nil
	}
	m := txn.GetMap("m")
	if _, ok := v.MapGet(m, "landed"); !ok {
		m.Set(txn, "landed", true)
	}
	return nil
}

// Under RelayRewrittenOnceStored a guarded landing the room's repair wrote
// in is relayed to every peer once its commit is stored, and to no peer
// when it is not, while the predecessor that let it land is relayed at
// once; a landing the repair left alone is relayed at once, as without the
// option.
func TestInteg_RelayRewrittenOnceStored_AGuardedLandingWaitsForItsStore(t *testing.T) {
	for _, tc := range []struct {
		name    string
		repair  bool
		verdict storeVerdict
	}{
		{"repaired and stored", true, storeVerdict{stored: true}},
		{"repaired and not stored", true, storeVerdict{stored: false}},
		{"not repaired", false, storeVerdict{stored: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			gate := newGatedStore()
			srv, ts := onceStoredServer(t, storedGate{gate}, gate, func(d *crdt.Doc) {
				d.GetMap("m")
				d.SetGuardedParking(true)
				d.SetJudgedOrigins(func(any) bool { return true })
				d.SetApplyCheck(func(any, *crdt.ApplyView) error { return nil })
				if tc.repair {
					d.SetApplyRepair(markLandings)
				}
			}, nil)
			w := crdt.New(crdt.WithClientID(10))
			p := textUpdate(w, "P")
			sv := w.StateVector()
			text := w.GetText("t")
			w.Transact(func(txn *crdt.Transaction) { text.Insert(txn, 1, "U", nil) })
			u := crdt.EncodeStateAsUpdateV1(w, sv)
			senderDoc, watcherDoc := crdt.New(), crdt.New()
			require.NoError(t, crdt.ApplyUpdateV1(watcherDoc, p, nil))
			sender := hpDial(t, ts, "room", false, senderDoc)
			watcher := hpDial(t, ts, "room", false, watcherDoc)
			landed := func(d *crdt.Doc) bool {
				_, ok := d.GetMap("m").Get("landed")
				return ok
			}

			hpSend(t, sender, "room", tagSync, ygsync.EncodeUpdate(u))
			require.Equal(t, []uint64{1}, statusesFor(t, sender, 1), "a guarded struct commits nothing to store")
			require.Equal(t, 1, srv.GetDoc("room").PendingStats().Guarded)
			hpSend(t, watcher, "room", tagSync, ygsync.EncodeUpdate(p))
			gate.waitStore(t)
			require.NotEmpty(t, relayWithin(t, sender, senderDoc, 5*time.Second), "the predecessor is relayed at once")
			if !tc.repair {
				require.Equal(t, "PU", senderDoc.GetText("t").ToString(), "a landing the repair left alone is relayed at once")
				gate.release <- storeVerdict{stored: true}
				return
			}
			require.Equal(t, "P", senderDoc.GetText("t").ToString(), "the landing waits")
			gate.release <- storeVerdict{stored: true}
			gate.waitStore(t)
			require.Empty(t, relayWithin(t, sender, senderDoc, 300*time.Millisecond), "the landing waits for its own store")

			gate.release <- tc.verdict
			events, updates, _ := sentEvents(t, watcher, 1)
			if !tc.verdict.stored {
				require.Equal(t, []string{"status:0"}, events, "the landing is relayed to no peer")
				require.Empty(t, relayWithin(t, sender, senderDoc, 300*time.Millisecond))
				require.True(t, landed(srv.GetDoc("room")), "the room holds the repair")
				require.False(t, landed(senderDoc))
				return
			}
			require.Equal(t, []string{"update", "status:1"}, events, "the landing, then the predecessor's answer")
			require.NoError(t, crdt.ApplyUpdateV1(watcherDoc, updates[0], nil))
			require.NotEmpty(t, relayWithin(t, sender, senderDoc, 5*time.Second))
			for name, doc := range map[string]*crdt.Doc{"sender": senderDoc, "watcher": watcherDoc} {
				require.Equal(t, "PU", doc.GetText("t").ToString(), name)
				require.True(t, landed(doc), "%s holds the repair", name)
			}
		})
	}
}
