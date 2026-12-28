// Memoized semantic tree — a reactive, incrementally-memoized fold tree.
//
// One Memo slot per node folds (node value, [child derived values]). Editing one
// node recomputes only its ANCESTOR CHAIN; a sibling subtree's derived slot stays
// cached. A node edit that does not change the folded value does not re-run a
// downstream consumer (the Memo equality guard).
//
// Composes over the reactive Context/Cell/Memo primitives in core.go. Ported from
// lazily-dart lib/src/sem_tree.dart (which mirrors lazily-js src/sem-tree.js).
// Conforms to lazily-spec conformance/collections/semtree_incremental.json.
package lazily

import (
	"fmt"
	"sort"
)

// FoldFn combines a node's value with its children's derived values.
type FoldFn[V, D any] func(value V, childDerived []D) D

// TreeNodeSpec is a node spec for building a SemTree.
type TreeNodeSpec[V any] struct {
	ID       string
	Value    V
	Children *TreeNodeChildren[V]
}

// TreeNodeChildren describes the ordered children of a TreeNodeSpec. Order is
// optional; when nil the child keys of Values are used (sorted for determinism —
// see note in BuildSemTree).
type TreeNodeChildren[V any] struct {
	Order  []string
	Values map[string]TreeNodeSpec[V]
}

// semChildKeys boxes the ordered child-key list behind a comparable pointer so it
// can live in a Cell (Cell requires a comparable value type, and Go slices are not
// comparable). Each mutation installs a fresh pointer, so the Cell's != guard
// always fires on a real change — mirroring Dart's list-identity semantics.
type semChildKeys struct {
	order []string
}

// semNode is one tree node: its value cell, its ordered-child-keys cell, the memo
// handles of its children, and its own folded memo slot.
type semNode[V comparable, D comparable] struct {
	id            string
	valueCell     *Source[V]
	childKeysCell *Source[*semChildKeys]
	children      map[string]*semNode[V, D]
	slot          *Computed[D]
}

// SemTree is a memoized semantic tree.
//
// Build via BuildSemTree. The child-slot map is fixed at build time; inserting a
// brand-new child requires a fresh build (mirrors lazily-rs/lazily-kt). Removals
// mutate the parent's child-keys cell.
type SemTree[V comparable, D comparable] struct {
	ctx    *Context
	fold   FoldFn[V, D]
	nodes  map[string]*semNode[V, D]
	rootID string
}

// BuildSemTree builds a SemTree from rootSpec using fold.
func BuildSemTree[V comparable, D comparable](
	ctx *Context,
	rootSpec TreeNodeSpec[V],
	fold FoldFn[V, D],
) *SemTree[V, D] {
	tree := &SemTree[V, D]{
		ctx:   ctx,
		fold:  fold,
		nodes: map[string]*semNode[V, D]{},
	}
	tree.rootID = rootSpec.ID
	tree.build(rootSpec)
	return tree
}

// semOpenNode is a node whose children are being built.
type semOpenNode[V comparable, D comparable] struct {
	node       *semNode[V, D]
	keys       []string
	specs      map[string]TreeNodeSpec[V]
	next       int
	childOrder []string
}

// build creates the nodes, each before its children and each slot after them.
// An explicit stack, because the tree nests as deep as its document.
func (t *SemTree[V, D]) build(rootSpec TreeNodeSpec[V]) {
	open := []*semOpenNode[V, D]{t.openNode(rootSpec)}
	for len(open) > 0 {
		top := open[len(open)-1]
		if top.next < len(top.keys) {
			spec, ok := top.specs[top.keys[top.next]]
			top.next++
			if ok {
				open = append(open, t.openNode(spec))
			}
			continue
		}
		open = open[:len(open)-1]
		t.finishNode(top.node, top.childOrder)
		if len(open) > 0 {
			parent := open[len(open)-1]
			parent.childOrder = append(parent.childOrder, top.node.id)
			parent.node.children[top.node.id] = top.node
		}
	}
}

func (t *SemTree[V, D]) openNode(spec TreeNodeSpec[V]) *semOpenNode[V, D] {
	node := &semNode[V, D]{
		id:        spec.ID,
		valueCell: NewSource[V](t.ctx, spec.Value),
		children:  map[string]*semNode[V, D]{},
	}
	t.nodes[spec.ID] = node

	open := &semOpenNode[V, D]{node: node, childOrder: []string{}}
	if kids := spec.Children; kids != nil {
		open.specs = kids.Values
		open.keys = kids.Order
		if open.keys == nil {
			// Dart falls back to values.keys (insertion order). Go maps have no
			// stable iteration order, so sort for determinism. The conformance
			// fixtures always supply an explicit order.
			open.keys = sortedTreeChildKeys(kids.Values)
		}
	}
	return open
}

func (t *SemTree[V, D]) finishNode(node *semNode[V, D], childOrder []string) {
	node.childKeysCell = NewSource[*semChildKeys](t.ctx, &semChildKeys{order: childOrder})

	// Register the memo AFTER childKeysCell is set, so the memo observes it.
	node.slot = NewComputed[D](t.ctx, func(c *Compute) D {
		v := Get(c, node.valueCell)
		keys := Get(c, node.childKeysCell)
		t.computeBelow(node, keys)
		ds := make([]D, 0, len(keys.order))
		for _, kid := range keys.order {
			if child, ok := node.children[kid]; ok {
				ds = append(ds, Get(c, child.slot))
			}
		}
		return t.fold(v, ds)
	})
}

// computeBelow computes the uncached nodes below node, children first and left
// to right: the order in which nested reads compute them. The reads that follow
// find every child cached, so no read nests deeper than one level.
func (t *SemTree[V, D]) computeBelow(node *semNode[V, D], keys *semChildKeys) {
	stack := appendUncached(nil, node, keys)
	if len(stack) == 0 {
		return
	}
	// Parents first and right to left: the reverse of the order to compute in.
	var order []*semNode[V, D]
	for len(stack) > 0 {
		below := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		order = append(order, below)
		stack = appendUncached(stack, below, below.childKeysCell.Peek())
	}
	left := len(order)
	defer func() {
		if left == 0 {
			return
		}
		// The fold of order[left-1] panicked. Nested reads would have
		// subscribed every node on the way down to it, so that an edit below
		// still reaches the readers above.
		for _, reader := range append(order[:left], node) {
			self := reader.slot.self
			reader.valueCell.trackTo(self)
			reader.childKeysCell.trackTo(self)
			for _, kid := range reader.childKeysCell.Peek().order {
				if child, ok := reader.children[kid]; ok {
					child.slot.trackTo(self)
				}
			}
		}
	}()
	for ; left > 0; left-- {
		order[left-1].slot.Get()
	}
}

// appendUncached appends the children of node that a read would compute.
func appendUncached[V comparable, D comparable](out []*semNode[V, D], node *semNode[V, D], keys *semChildKeys) []*semNode[V, D] {
	for _, kid := range keys.order {
		if child, ok := node.children[kid]; ok && !child.slot.cachedNow() {
			out = append(out, child)
		}
	}
	return out
}

// SetValue sets the value of node id. Returns an error if the node is absent.
func (t *SemTree[V, D]) SetValue(id string, value V) error {
	node, ok := t.nodes[id]
	if !ok {
		return fmt.Errorf("SemTree: unknown node %s", id)
	}
	node.valueCell.Set(value)
	return nil
}

// RemoveChild removes childID from parentID's ordered children. Returns an error
// if the parent is absent.
func (t *SemTree[V, D]) RemoveChild(parentID, childID string) error {
	node, ok := t.nodes[parentID]
	if !ok {
		return fmt.Errorf("SemTree: unknown parent node %s", parentID)
	}
	prev := node.childKeysCell.Peek().order
	filtered := make([]string, 0, len(prev))
	for _, k := range prev {
		if k != childID {
			filtered = append(filtered, k)
		}
	}
	node.childKeysCell.Set(&semChildKeys{order: filtered})
	return nil
}

// Value returns the root's derived value (reactive read).
func (t *SemTree[V, D]) Value() D {
	return t.nodes[t.rootID].slot.Get()
}

// NodeValue returns the derived value of node id and true, or the zero value and
// false if the node is absent.
func (t *SemTree[V, D]) NodeValue(id string) (D, bool) {
	node, ok := t.nodes[id]
	if !ok || node.slot == nil {
		var zero D
		return zero, false
	}
	return node.slot.Get(), true
}

// IsCached reports whether node id's derived value is currently cached.
func (t *SemTree[V, D]) IsCached(id string) bool {
	node, ok := t.nodes[id]
	if !ok || node.slot == nil {
		return false
	}
	return node.slot.cachedNow()
}

// RootHandle returns the root slot handle.
func (t *SemTree[V, D]) RootHandle() *Computed[D] {
	return t.nodes[t.rootID].slot
}

// NodeHandle returns the slot handle for node id and true, or nil and false if the
// node is absent.
func (t *SemTree[V, D]) NodeHandle(id string) (*Computed[D], bool) {
	node, ok := t.nodes[id]
	if !ok {
		return nil, false
	}
	return node.slot, true
}

func sortedTreeChildKeys[V any](m map[string]TreeNodeSpec[V]) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
