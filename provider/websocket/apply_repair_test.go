package websocket_test

import (
	"context"
	"errors"
	"fmt"
	"net/http/httptest"
	"testing"

	gws "github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"

	"github.com/reearth/ygo/crdt"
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
