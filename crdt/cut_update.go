package crdt

import (
	"cmp"
	"slices"

	"github.com/reearth/ygo/encoding"
)

// ClockRange is the half-open interval [Clock, Clock+Len) of one Yjs client.
// Clocks and lengths are measured in Yjs clocks (UTF-16 units for text).
type ClockRange struct {
	Clock uint64
	Len   uint64
}

// CutUpdateV1 separates the structs in from's client-clock ranges from update.
// kept contains every other struct and the whole delete set; cut contains the
// selected structs and no deletions. A Skip occupies each removed range in
// kept. Ranges may overlap or arrive unordered. A boundary inside a struct
// splits its content, using the same clock and origin rules as a Yjs split.
func CutUpdateV1(update []byte, from map[ClientID][]ClockRange) (kept, cut []byte, err error) {
	defer func() {
		if r := recover(); r != nil {
			kept, cut, err = nil, nil, recoveredApplyErr(r)
		}
	}()
	all, ds, err := decodeStructsV1(New(), update)
	if err != nil {
		return nil, nil, err
	}
	take := make(map[ClientID][]*Item)
	for client, items := range all {
		for _, r := range from[client] {
			if _, err := structEnd(r.Clock, r.Len); err != nil {
				return nil, nil, err
			}
		}
		normalized := mergeRanges(from[client])
		var left []*Item
		at := 0
		for _, item := range items {
			end := item.ID.Clock + item.Content.Len()
			for at < len(normalized) && normalized[at].Clock+normalized[at].Len <= item.ID.Clock {
				at++
			}
			for k := at; k < len(normalized) && normalized[k].Clock < end; k++ {
				r := normalized[k]
				start, stop := max(item.ID.Clock, r.Clock), min(end, r.Clock+r.Len)
				if start >= stop {
					continue
				}
				if start > item.ID.Clock {
					right := splitCutItem(item, start-item.ID.Clock)
					left = append(left, item)
					item = right
				}
				var right *Item
				if stop < end {
					right = splitCutItem(item, stop-item.ID.Clock)
				}
				take[client] = append(take[client], item)
				left = append(left, &Item{ID: item.ID, Content: &contentSkip{length: stop - start}})
				item = right
				if item == nil {
					break
				}
			}
			if item != nil {
				left = append(left, item)
			}
		}
		all[client] = left
	}
	return encodeCutStoreV1(all, ds), encodeStructStoreV1(take, newDeleteSet(), nil), nil
}

// mergeRanges is ranges in clock order, with those that overlap or touch joined
// and the empty ones left out. The end of each must be a clock.
func mergeRanges(ranges []ClockRange) []ClockRange {
	sorted := slices.Clone(ranges)
	slices.SortFunc(sorted, func(a, b ClockRange) int { return cmp.Compare(a.Clock, b.Clock) })
	merged := sorted[:0]
	for _, r := range sorted {
		if r.Len == 0 {
			continue
		}
		if n := len(merged); n > 0 && r.Clock <= merged[n-1].Clock+merged[n-1].Len {
			last := &merged[n-1]
			last.Len = max(last.Clock+last.Len, r.Clock+r.Len) - last.Clock
		} else {
			merged = append(merged, r)
		}
	}
	return merged
}

// splitCutItem splits a decoded, unintegrated struct without touching any
// document. The right half inherits its parent through the left half's ID.
func splitCutItem(item *Item, offset uint64) *Item {
	right := *item
	right.Content = spliceDecoded(item.Content, offset)
	right.ID.Clock += offset
	if !item.isGCOrphan() {
		right.Origin = &ID{Client: item.ID.Client, Clock: right.ID.Clock - 1}
	}
	return &right
}

// spliceDecoded is c.Splice(offset) at the cost of what is before offset. Splice
// copies the values behind it, so an array that is cut at each of its values would be
// copied as often as it is long. The right half keeps the array that was cut alive.
func spliceDecoded(c Content, offset uint64) Content {
	switch c := c.(type) {
	case *ContentAny:
		right := &ContentAny{c.Vals[offset:]}
		c.Vals = slices.Clone(c.Vals[:offset])
		return right
	case *ContentJSON:
		right := &ContentJSON{c.Vals[offset:]}
		c.Vals = slices.Clone(c.Vals[:offset])
		return right
	}
	return c.Splice(offset)
}

// encodeCutStoreV1 also writes leading and trailing skips. The ordinary merge
// encoder synthesizes internal gaps but intentionally omits those edge skips.
func encodeCutStoreV1(perClient map[ClientID][]*Item, ds DeleteSet) []byte {
	clients := clientsSorted(perClient)
	return encoding.EncodeBytes(func(enc *encoding.Encoder) {
		groups := 0
		for _, c := range clients {
			if len(perClient[c]) > 0 {
				groups++
			}
		}
		enc.WriteVarUint(uint64(groups))
		for _, c := range clients {
			items := perClient[c]
			if len(items) == 0 {
				continue
			}
			count := len(items)
			for i := 1; i < len(items); i++ {
				if items[i].ID.Clock > items[i-1].ID.Clock+items[i-1].Content.Len() {
					count++
				}
			}
			enc.WriteVarUint(uint64(count))
			enc.WriteVarUint(uint64(c))
			enc.WriteVarUint(items[0].ID.Clock)
			next := items[0].ID.Clock
			for _, item := range items {
				if item.ID.Clock > next {
					enc.WriteUint8(10)
					enc.WriteVarUint(item.ID.Clock - next)
				}
				if skip, ok := item.Content.(*contentSkip); ok {
					enc.WriteUint8(10)
					enc.WriteVarUint(skip.length)
				} else {
					encodeItem(enc, item, 0)
				}
				next = item.ID.Clock + item.Content.Len()
			}
		}
		encodeDeleteSet(enc, ds)
	})
}
