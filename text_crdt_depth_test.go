package lazily

import (
	"math/rand"
	"reflect"
	"runtime/debug"
	"sort"
	"strings"
	"testing"
)

// Every walk whose depth follows a frame or a document uses an explicit stack,
// so depth is limited by memory. A goroutine stack overflow cannot be recovered
// and ends the process, but by default only at 1 GB. These tests lower that
// limit, so a walk that recurses once per level fails here at a depth that is
// cheap to build.

const walkDepth = 50000

// shallowStack runs body in a subtest, on a fresh goroutine of at most 1 MB.
func shallowStack(t *testing.T, name string, body func(t *testing.T)) {
	t.Helper()
	limitedStack(t, 1<<20, name, body)
}

func limitedStack(t *testing.T, limit int, name string, body func(t *testing.T)) {
	t.Helper()
	defer debug.SetMaxStack(debug.SetMaxStack(limit))
	t.Run(name, body)
}

func walkLetters(n int) string {
	return strings.Repeat("abcdefghijklmnopqrstuvwxyz", n/26+1)[:n]
}

func TestDeepWalkText(t *testing.T) {
	text := walkLetters(walkDepth)
	// Read, export, apply, edit, merge and collect.
	exercise := func(t *testing.T, crdt *TextCrdt) {
		if crdt.Text() != text {
			t.Fatal("read")
		}
		applied := NewTextCrdt(90)
		applied.ApplyDelta(crdt.DeltaSince(nil))
		if applied.Text() != text {
			t.Fatal("remote ops")
		}
		fork := crdt.Fork(91)
		fork.Insert(len(text)/2, "|")
		fork.Delete(0)
		crdt.Merge(fork)
		want := text[1:len(text)/2] + "|" + text[len(text)/2:]
		if crdt.Text() != want {
			t.Fatal("merge")
		}
		if crdt.GcWith(func(OpId) bool { return true }) > 1 || crdt.Text() != want {
			t.Fatal("collect")
		}
	}
	shallowStack(t, "one author", func(t *testing.T) { exercise(t, TextCrdtFromStr(1, text)) })
	shallowStack(t, "two authors in turn", func(t *testing.T) {
		ops := make([]TextOp, len(text))
		for i := range ops {
			ops[i] = TextOp{Id: OpId{int64(i + 1), int64(1 + i%2)}, Ch: text[i : i+1]}
			if i > 0 {
				ops[i].Origin = &ops[i-1].Id
			}
		}
		crdt := NewTextCrdt(3)
		crdt.ApplyDelta(ops)
		exercise(t, crdt)
	})
	shallowStack(t, "a chain of tombstones", func(t *testing.T) {
		ops := TextCrdtFromStr(1, text).DeltaSince(nil)
		for i := range ops {
			ops[i].Deleted = &OpId{int64(len(text) + 1), 1}
		}
		crdt := NewTextCrdt(3)
		crdt.ApplyDelta(ops)
		if got := crdt.GcWith(func(OpId) bool { return true }); got != len(text) {
			t.Fatalf("collected %d of %d", got, len(text))
		}
	})
	shallowStack(t, "an op with the id of the document start", func(t *testing.T) {
		crdt := NewTextCrdt(3)
		crdt.ApplyDelta([]TextOp{{Ch: "a"}, {Id: OpId{1, 1}, Ch: "b", Origin: &OpId{}}})
		if got := crdt.Text(); got != "ba" {
			t.Fatalf("text %q", got)
		}
	})
}

// unknownField is a frame that carries value under a name no message has.
// knownField is a frame that carries value as from_epoch, with room for one
// more field.
// A length prefix is a claim. Allocating for it let five bytes ask for more
// memory than a machine has, which ends the process like a stack overflow does.
// The library against the recursive walk it replaced, on small random inputs:
// same results, same order, same errors.
func TestDeepWalkReferenceText(t *testing.T) {
	for seed := int64(0); seed < 300; seed++ {
		rng := rand.New(rand.NewSource(seed))
		crdt := NewTextCrdt(9)
		var ids []OpId
		for i := 1; i <= 40; i++ {
			op := TextOp{Id: OpId{int64(i), int64(rng.Intn(3) + 1)}, Ch: string(rune('a' + i%26))}
			if len(ids) > 0 && rng.Intn(5) > 0 {
				origin := ids[len(ids)-1-rng.Intn(min(len(ids), 4))]
				op.Origin = &origin
			}
			if rng.Intn(3) == 0 {
				op.Deleted = &OpId{int64(100 + i), int64(rng.Intn(2) + 1)}
			}
			ids = append(ids, op.Id)
			crdt.ApplyDelta([]TextOp{op})
		}
		var walk func(origin *OpId, all bool) []OpId
		walk = func(origin *OpId, all bool) []OpId {
			var kids, out []OpId
			for id, e := range crdt.elems {
				if reflect.DeepEqual(e.origin, origin) {
					kids = append(kids, id)
				}
			}
			sort.Slice(kids, func(i, j int) bool { return kids[i].Compare(kids[j]) > 0 })
			for _, id := range kids {
				if all || crdt.elems[id].deleted == nil {
					out = append(out, id)
				}
				id := id
				out = append(out, walk(&id, all)...)
			}
			return out
		}
		for _, all := range []bool{false, true} {
			if got, want := crdt.orderedIds(all), walk(nil, all); !reflect.DeepEqual(got, want) {
				t.Fatalf("seed %d: order %v, want %v", seed, got, want)
			}
		}

		// Collection to a fixpoint, one scan at a time.
		stable := func(id OpId) bool { return id.Peer == 1 }
		want := crdt.Clone()
		for removed := true; removed; {
			removed = false
			referenced := map[OpId]bool{}
			for _, e := range want.elems {
				if e.origin != nil {
					referenced[*e.origin] = true
				}
			}
			for id, e := range want.elems {
				if e.deleted != nil && stable(*e.deleted) && !referenced[id] {
					delete(want.elems, id)
					removed = true
				}
			}
		}
		before := len(crdt.elems)
		if got := crdt.GcWith(stable); got != before-len(want.elems) || !reflect.DeepEqual(crdt.elems, want.elems) {
			t.Fatalf("seed %d: collected %d of %d, want %d left", seed, got, before, len(want.elems))
		}
	}
}
