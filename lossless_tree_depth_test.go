package lazily

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math/rand"
	"reflect"
	"strings"
	"testing"
)

func TestDeepWalkKeys(t *testing.T) {
	shallowStack(t, "bytes", func(t *testing.T) {
		lo := bytes.Repeat([]byte{255}, walkDepth)
		if key := keyBetween(lo, nil); !bytes.Equal(key, append(lo, 128)) {
			t.Fatalf("key of %d bytes", len(key))
		}
	})
	shallowStack(t, "ints", func(t *testing.T) {
		lo := make([]int, walkDepth)
		for i := range lo {
			lo[i] = 255
		}
		if key := treeKeyBetween(lo, nil); !reflect.DeepEqual(key, append(lo, 128)) {
			t.Fatalf("key of %d ints", len(key))
		}
	})
}

func TestDeepWalkLosslessTree(t *testing.T) {
	tree := NewLosslessTreeCrdt(1)
	parent := TreeRoot
	for i := 0; i < walkDepth; i++ {
		parent = tree.CreateNode(parent, nil, TreeNodeSeedElement{"e"})
	}
	tree.CreateNode(parent, nil, TreeNodeSeedLeaf{LeafKindRaw, "leaf"})
	wire, err := json.Marshal(tree.Diff(NewTreeVersionFrontier()))
	if err != nil {
		t.Fatal(err)
	}
	receive := func(t *testing.T, reversed bool) {
		update, err := TreeUpdateFromWire(wire)
		if err != nil {
			t.Fatal(err)
		}
		if ops := update.Ops; reversed {
			for i, j := 0, len(ops)-1; i < j; i, j = i+1, j-1 {
				ops[i], ops[j] = ops[j], ops[i]
			}
		}
		other := NewLosslessTreeCrdt(2)
		other.ApplyUpdate(update)
		if other.Render() != "leaf" || other.Fork(3).Render() != "leaf" {
			t.Fatal("render")
		}
		if got := len(other.Diff(NewTreeVersionFrontier()).Ops); got != walkDepth+1 {
			t.Fatalf("diff of %d ops", got)
		}
	}
	shallowStack(t, "parents first", func(t *testing.T) { receive(t, false) })
	shallowStack(t, "children first", func(t *testing.T) { receive(t, true) })
	shallowStack(t, "a long leaf", func(t *testing.T) {
		id, text := OpId{1, 1}, walkLetters(walkDepth)
		other := NewLosslessTreeCrdt(2)
		other.ApplyUpdate(TreeUpdate{Ops: []TreeOp{{id, TreeOpCreateNode{
			Id: id, Sort: TreeSortKey{Frac: []int{128}, Peer: 1}, Seed: TreeNodeSeedLeaf{LeafKindRaw, text},
		}}}})
		if other.Render() != text {
			t.Fatal("render")
		}
	})
}

// The library against the recursive walk it replaced, on small random inputs:
// same results, same order, same errors.
func TestDeepWalkReferenceKeys(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	digits := []int{0, 1, 127, 128, 254, 255}
	key := func() ([]byte, []int) {
		if rng.Intn(4) == 0 {
			return nil, nil
		}
		bytes, ints := []byte{}, []int{}
		for n := rng.Intn(6); n > 0; n-- {
			d := digits[rng.Intn(len(digits))]
			bytes, ints = append(bytes, byte(d)), append(ints, d)
		}
		return bytes, ints
	}
	for i := 0; i < 20000; i++ {
		lo, loInts := key()
		hi, hiInts := key()
		if got, want := keyBetween(lo, hi), recursiveKeyBetween(lo, hi); !reflect.DeepEqual(got, want) {
			t.Fatalf("keyBetween(%v, %v) = %v, want %v", lo, hi, got, want)
		}
		if got, want := treeKeyBetween(loInts, hiInts), recursiveTreeKeyBetween(loInts, hiInts); !reflect.DeepEqual(got, want) {
			t.Fatalf("treeKeyBetween(%v, %v) = %v, want %v", lo, hi, got, want)
		}
	}
}

func TestDeepWalkReferenceLosslessTree(t *testing.T) {
	for seed := int64(0); seed < 200; seed++ {
		rng := rand.New(rand.NewSource(seed))
		tree := NewLosslessTreeCrdt(1)
		elements, leaves := []OpId{TreeRoot}, []OpId{}
		for step := 0; step < 40; step++ {
			parent := elements[rng.Intn(len(elements))]
			var after *OpId
			if kids := tree.Children(parent); len(kids) > 0 && rng.Intn(2) == 0 {
				after = &kids[rng.Intn(len(kids))]
			}
			switch k := rng.Intn(8); {
			case k < 2:
				elements = append(elements, tree.CreateNode(parent, after, TreeNodeSeedElement{"e"}))
			case k == 2 && len(leaves) > 0:
				tree.TombstoneNode(leaves[rng.Intn(len(leaves))])
			case k == 3 && len(leaves) > 0:
				leaf := leaves[rng.Intn(len(leaves))]
				tree.EditLeaf(leaf, 0, 0, "x")
			case k == 4 && len(leaves) > 0:
				if leaf := leaves[rng.Intn(len(leaves))]; len(tree.LeafText(leaf)) > 0 {
					leaves = append(leaves, tree.SplitLeaf(leaf, 1))
				}
			default:
				leaves = append(leaves, tree.CreateNode(parent, after, TreeNodeSeedLeaf{LeafKindToken, fmt.Sprintf("<%d>", step)}))
			}
		}
		var render func(id OpId) string
		render = func(id OpId) string {
			if tree.LeafKind(id) != "" {
				return tree.LeafText(id)
			}
			var out strings.Builder
			for _, child := range tree.Children(id) {
				out.WriteString(render(child))
			}
			return out.String()
		}
		if got, want := tree.Render(), render(TreeRoot); got != want {
			t.Fatalf("seed %d: render %q, want %q", seed, got, want)
		}

		// Shuffled delivery in batches, some ops twice or never.
		ops := tree.Diff(NewTreeVersionFrontier()).Ops
		rng.Shuffle(len(ops), func(i, j int) { ops[i], ops[j] = ops[j], ops[i] })
		ops = append(ops[rng.Intn(2):], ops[:5]...)
		got, want := NewLosslessTreeCrdt(2), NewLosslessTreeCrdt(2)
		for len(ops) > 0 {
			n := min(len(ops), 1+rng.Intn(30))
			got.ApplyUpdate(TreeUpdate{Ops: ops[:n]})
			for _, op := range ops[:n] {
				if !want.frontier.Contains(op.Id) {
					want.buffered = append(want.buffered, op)
				}
			}
			for progressed := true; progressed; {
				progressed = false
				pending := want.buffered
				want.buffered = nil
				for _, op := range pending {
					if want.frontier.Contains(op.Id) {
						continue
					}
					if _, blocked := want.missingDependency(op); blocked {
						want.buffered = append(want.buffered, op)
						continue
					}
					want.applyOp(op)
					want.record(op)
					progressed = true
				}
			}
			ops = ops[n:]
			if !reflect.DeepEqual(got.log, want.log) || !reflect.DeepEqual(got.buffered, want.buffered) || got.Render() != want.Render() {
				t.Fatalf("seed %d: delivery order differs\n got %v\nwant %v", seed, got.log, want.log)
			}
		}
	}
}

func recursiveKeyBetween(lo, hi []byte) []byte {
	loLen := len(lo)
	hiLen := len(hi)
	capLen := loLen + hiLen + 2
	result := []byte{}
	i := 0
	for i <= capLen {
		a := 0
		if i < loLen {
			a = int(lo[i])
		}
		b := 256
		if hi != nil {
			if i < hiLen {
				b = int(hi[i])
			} else {
				b = 0
			}
		}
		if a+1 < b {
			result = append(result, byte((a+b)/2))
			return result
		}
		result = append(result, byte(a))
		i++
		if a < b {
			// Dropped below hi; append the midpoint to +∞.
			var tail []byte
			if i < loLen {
				tail = recursiveKeyBetween(lo[i:], nil)
			} else {
				tail = recursiveKeyBetween(nil, nil)
			}
			result = append(result, tail...)
			return result
		}
		// a == b: shared prefix, continue.
	}
	result = append(result, 128)
	return result
}

func recursiveTreeKeyBetween(lo, hi []int) []int {
	result := []int{}
	i := 0
	loLen := 0
	if lo != nil {
		loLen = len(lo)
	}
	hiLen := 0
	if hi != nil {
		hiLen = len(hi)
	}
	cap := loLen + hiLen + 2
	for i <= cap {
		var a int
		if lo != nil && i < len(lo) {
			a = lo[i]
		} else {
			a = 0
		}
		var b int
		if hi == nil {
			b = 256
		} else if i < len(hi) {
			b = hi[i]
		} else {
			b = 0
		}
		if a+1 < b {
			result = append(result, (a+b)/2)
			return result
		}
		result = append(result, a)
		i++
		if a < b {
			var loTail []int
			if lo != nil && i <= len(lo) {
				loTail = lo[i:]
			}
			result = append(result, recursiveTreeKeyBetween(loTail, nil)...)
			return result
		}
	}
	result = append(result, 128)
	return result
}
