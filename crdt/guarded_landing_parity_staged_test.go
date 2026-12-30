package crdt_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/reearth/ygo/crdt"
)

// With staged replay "m" is its own message's, so nothing after it is saved while
// its landing fails. The page is told so each time, "m" keeps its place in the
// queue, and all of it goes in at the first connection where "m" can land.
func TestUnit_GuardedLandingParity_StagedReplayLeavesTheRestWithThePage(t *testing.T) {
	staged := func(room *crdt.Doc) {
		room.SetStagedReplay(func(any) []crdt.OwedPart { return nil })
		room.SetGuardedRetry(func(any, uint64) bool { return true })
	}
	for _, c := range []struct {
		name   string
		panics bool
		raised any
	}{{"error", false, nil}, {"panic", true, errLandingCheck}} {
		t.Run(c.name, func(t *testing.T) {
			// waits is a step that saves nothing more after "n".
			waits := func(landings int) parityStep {
				return parityStep{Text: "n", Waiting: 1, Landings: landings, Panicked: c.raised}
			}

			steps, errs := parityTrace(t, c.panics, false, staged)
			assert.Equal(t, []parityStep{
				{Waiting: 1, Acked: true},
				{Text: "n", Waiting: 1, Landings: 1},
				waits(2),
				{Text: "nmxy", Landings: 3, Acked: true},
			}, steps)
			var partial *crdt.PartialApplyError
			require.ErrorAs(t, errs[1], &partial)
			assert.Equal(t, map[crdt.ClientID][]crdt.ClockRange{10: {{Clock: 1, Len: 2}}}, partial.Rest)
			assert.Equal(t, c.raised, partial.Panic)
			if !c.panics {
				require.ErrorIs(t, errs[2], crdt.ErrPendingCap)
			}

			steps, _ = parityTrace(t, c.panics, true, staged)
			assert.Equal(t, []parityStep{
				{Waiting: 1, Acked: true},
				{Text: "n", Waiting: 1, Landings: 1, Acked: !c.panics, Panicked: c.raised},
				waits(2), waits(3),
				{Text: "nmxy", Landings: 4, Acked: true},
			}, steps)
		})
	}
}
