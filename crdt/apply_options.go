package crdt

import (
	"cmp"
	"slices"
	"sort"
)

// ApplyOption changes one apply of a remote update: an ApplyUpdateV1With
// call's, or each prior's in a Doc.Speculate call given the option. With no
// option an apply runs as ApplyUpdateV1 runs it.
type ApplyOption func(*applyOptions)

// applyOptions is the switches of one apply, which the apply's transaction
// carries (Transaction.apply).
type applyOptions struct {
	noFormatCleanup bool
	noPendingRetry  bool
	// A guarded landing's drain is judged under its private ordinary-drain
	// origin, not the landing's; it needs no retained origin value.
	guardedDrain bool
}

// WithoutFormatCleanup applies the update with no format cleanup after it:
// the local transaction that otherwise follows a remote change to formatted
// text, to delete the format markers it left redundant (WithFormatCleanup),
// does not run for this apply, as for a document built
// WithFormatCleanup(false).
func WithoutFormatCleanup() ApplyOption {
	return func(o *applyOptions) { o.noFormatCleanup = true }
}

// WithoutPendingRetry applies the update with no retry of what the document
// held parked before it. An apply otherwise retries the structs of its
// pending queue whose missing clocks the update brought, and every parked
// delete range, even where no struct waits; with this option both stay
// parked, as a local transaction leaves them, until a later apply retries
// them. What the update itself cannot integrate parks as usual.
func WithoutPendingRetry() ApplyOption {
	return func(o *applyOptions) { o.noPendingRetry = true }
}

func (o ApplyOption) speculate(s *speculateOptions) { o(&s.apply) }

// SpeculateOption changes one Doc.Speculate call. Every ApplyOption is one,
// for the apply of each prior; WithEncodeStructCount is Speculate's own.
type SpeculateOption interface {
	speculate(*speculateOptions)
}

type speculateOptions struct {
	apply         applyOptions
	reportStructs func(structs int)
}

type speculateOption func(*speculateOptions)

func (o speculateOption) speculate(s *speculateOptions) { o(s) }

// WithEncodeStructCount has Speculate call report once fn's transaction has
// finished, before the document is restored, with the number of structs the
// document's full V1 encode (EncodeStateAsUpdateV1 with a nil state vector)
// would write then: the structs of its store and those it holds parked, with
// a skip struct before each parked struct that a clock gap separates from
// the structs below it. That is the count an apply of the encoded update
// compares with its cap on the structs one update may carry, 1<<20. Speculate
// counts it without encoding: its cost is the store's clients and the parked
// structs, not the document's structs. report runs under the document's write
// lock, so it must not call a method that takes the lock. It is not called
// when an apply of a prior or fn fails.
func WithEncodeStructCount(report func(structs int)) SpeculateOption {
	return speculateOption(func(s *speculateOptions) { s.reportStructs = report })
}

// encodeStructCountLocked is the number of structs, skip structs included,
// that encodeStateAsUpdateV1Locked(doc, nil) writes, where every parked part
// merges, as it does unless a part does not decode (mergeParts). With nothing
// parked the encode writes each struct of the store. With structs parked it
// merges each into the store's state as MergeUpdatesV1 does
// (buildMergeStore): a struct that another holds whole is left out, one
// that another holds in part is cut, and a clock gap before a struct is one
// skip struct (encodeStructStoreV1). Parked delete ranges add no struct.
// Caller must hold doc.mu.
func encodeStructCountLocked(doc *Doc) int {
	s := doc.store
	n := s.Count()
	if s.pending.heldStructs() == 0 {
		return n
	}
	parked := make([]parkedSpan, 0, s.pending.heldStructs())
	for _, it := range s.pending.items {
		// A merge drops a struct of no clocks (decodeStructsV1).
		if it != nil && it.Content.Len() > 0 {
			parked = append(parked, parkedSpan{it.ID.Client, it.ID.Clock, it.ID.Clock + it.Content.Len()})
		}
	}
	// Each client's spans in the order dedupClientStructs merges them: by
	// clock, the longer first.
	slices.SortFunc(parked, func(a, b parkedSpan) int {
		if c := cmp.Compare(a.client, b.client); c != 0 {
			return c
		}
		if c := cmp.Compare(a.start, b.start); c != 0 {
			return c
		}
		return cmp.Compare(b.end, a.end)
	})
	for i := 0; i < len(parked); {
		j := i + 1
		for j < len(parked) && parked[j].client == parked[i].client {
			j++
		}
		stored := s.clients[parked[i].client]
		n += mergedStructCount(stored, parked[i:j]) - len(stored)
		i = j
	}
	return n
}

// parkedSpan is the clocks a parked struct of client covers, [start, end).
type parkedSpan struct {
	client     ClientID
	start, end uint64
}

// mergedStructCount is the number of structs encodeStructStoreV1 writes for
// one client once dedupClientStructs has merged parked, in its order, with
// stored, the client's structs in the store, which run from clock 0 with no
// gap. A store struct comes before a parked span that starts where it starts
// and is no longer: of two equal structs either is kept, which counts the
// same. Only a parked span can leave a gap, so only one can follow a skip.
func mergedStructCount(stored []*Item, parked []parkedSpan) int {
	end := func(x int) uint64 { return stored[x].ID.Clock + stored[x].Content.Len() }
	n, i := 0, 0
	var covered uint64 // the end of the last struct kept
	started := false
	// takeStored merges stored[i:k], which keeps each struct that ends past
	// what is covered.
	takeStored := func(k int) {
		f := i
		if started {
			f += sort.Search(k-i, func(x int) bool { return end(i+x) > covered })
		}
		if f < k {
			n += k - f
			covered, started = end(k-1), true
		}
		i = k
	}
	for _, p := range parked {
		k := i + sort.Search(len(stored)-i, func(x int) bool { return stored[i+x].ID.Clock >= p.start })
		if k < len(stored) && stored[k].ID.Clock == p.start && end(k) >= p.end {
			k++
		}
		takeStored(k)
		if started && p.end <= covered {
			continue
		}
		if started && p.start > covered {
			n++ // the skip struct over the gap
		}
		n++
		covered, started = p.end, true
	}
	takeStored(len(stored))
	return n
}
