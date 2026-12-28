package lazily

// CRDT register primitives: multi-value register, PN counter, and the
// reactive-cell-backed CRDT bridge.
//
// The LWW register lives in seq_crdt.go (LwwRegister). This module adds the
// multi-value register (MvRegister), the positive-negative counter (PnCounter),
// and the reactive-cell CRDT bridge (CellCrdt).
//
// Ported from lazily-dart lib/src/registers.dart, which mirrors
// lazily-rs src/registers.rs. Conforms to lazily-spec protocol.md § Distributed
// and cell-model.md. Merge is commutative, associative, and idempotent.

import (
	"maps"
	"slices"
	"strconv"
)

// MvRegister is a multi-value register: concurrent writes are all kept, and a
// write replaces the values it observed.
//
// stamps and values are index-parallel: entry i is the value written under
// stamp i. The stamps of one peer must increase from write to write, as Hlc
// ensures.
type MvRegister[V any] struct {
	stamps []HlcStamp
	values []V
	// seen is the greatest stamp per peer that this replica has held, live or
	// replaced. It tells a value that was replaced here from one that is new.
	seen map[PeerId]HlcStamp
}

// NewMvRegister creates an empty multi-value register.
func NewMvRegister[V any]() *MvRegister[V] {
	return &MvRegister[V]{}
}

// Values returns the current visible values (concurrent writes = multiple,
// causal write = one). The returned slice is a copy.
func (r *MvRegister[V]) Values() []V {
	out := make([]V, len(r.values))
	copy(out, r.values)
	return out
}

// Write adds value under stamp and replaces the values whose stamps are in
// observedStamps. The others were written concurrently and stay. A nil
// observedStamps means the write observed nothing prior.
func (r *MvRegister[V]) Write(value V, stamp HlcStamp, observedStamps map[HlcStamp]struct{}) {
	r.keep(func(held HlcStamp) bool {
		_, observed := observedStamps[held]
		return !observed && held != stamp
	})
	r.stamps = append(r.stamps, stamp)
	r.values = append(r.values, value)
	r.see(stamp)
}

// Merge folds another MV register into this one (state-based, idempotent). A
// value that either side has replaced is dropped. Returns whether the values
// held here changed.
func (r *MvRegister[V]) Merge(other *MvRegister[V]) bool {
	changed := r.keep(func(held HlcStamp) bool {
		return !other.hasSeen(held) || other.containsStamp(held)
	})
	for i, stamp := range other.stamps {
		// A stamp seen here is still held or was replaced. Two entries of one
		// peer can be new at once, so seen is updated after the loop.
		if !r.hasSeen(stamp) {
			r.stamps = append(r.stamps, stamp)
			r.values = append(r.values, other.values[i])
			changed = true
		}
	}
	for _, stamp := range other.seen {
		r.see(stamp)
	}
	return changed
}

// ObservedStamps returns the stamps of the current values: what a write that
// replaces them all has observed. The returned map is a copy.
func (r *MvRegister[V]) ObservedStamps() map[HlcStamp]struct{} {
	out := make(map[HlcStamp]struct{}, len(r.stamps))
	for _, s := range r.stamps {
		out[s] = struct{}{}
	}
	return out
}

// Copy returns a deep copy of the register.
func (r *MvRegister[V]) Copy() *MvRegister[V] {
	return &MvRegister[V]{
		stamps: slices.Clone(r.stamps),
		values: slices.Clone(r.values),
		seen:   maps.Clone(r.seen),
	}
}

// keep drops the entries whose stamp fails want and returns whether it dropped
// any.
func (r *MvRegister[V]) keep(want func(HlcStamp) bool) bool {
	var stamps []HlcStamp
	var values []V
	for i, s := range r.stamps {
		if want(s) {
			stamps = append(stamps, s)
			values = append(values, r.values[i])
		}
	}
	dropped := len(stamps) < len(r.stamps)
	r.stamps, r.values = stamps, values
	return dropped
}

func (r *MvRegister[V]) containsStamp(stamp HlcStamp) bool {
	return slices.Contains(r.stamps, stamp)
}

func (r *MvRegister[V]) hasSeen(stamp HlcStamp) bool {
	seen, ok := r.seen[stamp.Peer]
	return ok && seen.GreaterEqual(stamp)
}

func (r *MvRegister[V]) see(stamp HlcStamp) {
	if r.hasSeen(stamp) {
		return
	}
	if r.seen == nil {
		r.seen = map[PeerId]HlcStamp{}
	}
	r.seen[stamp.Peer] = stamp
}

// PnCounter is a positive-negative counter (state-based CvRDT). Each peer owns
// its own positive and negative components; the value is the sum of all
// positives minus the sum of all negatives. Merge is component-wise max.
type PnCounter struct {
	peer     PeerId
	positive map[PeerId]int64
	negative map[PeerId]int64
}

// NewPnCounter creates a counter owned by peer.
func NewPnCounter(peer PeerId) *PnCounter {
	return &PnCounter{
		peer:     peer,
		positive: map[PeerId]int64{},
		negative: map[PeerId]int64{},
	}
}

// Peer returns the peer that owns this counter's local components.
func (c *PnCounter) Peer() PeerId { return c.peer }

// Increment adds 1 to this peer's positive component.
func (c *PnCounter) Increment() { c.IncrementBy(1) }

// IncrementBy adds amount to this peer's positive component.
func (c *PnCounter) IncrementBy(amount int64) {
	c.positive[c.peer] += amount
}

// Decrement adds 1 to this peer's negative component.
func (c *PnCounter) Decrement() { c.DecrementBy(1) }

// DecrementBy adds amount to this peer's negative component.
func (c *PnCounter) DecrementBy(amount int64) {
	c.negative[c.peer] += amount
}

// Value returns the current counter value: sum(positive) - sum(negative).
func (c *PnCounter) Value() int64 {
	var sum int64
	for _, v := range c.positive {
		sum += v
	}
	for _, v := range c.negative {
		sum -= v
	}
	return sum
}

// Merge folds another PN counter in via component-wise max (idempotent).
// Returns whether the value changed.
func (c *PnCounter) Merge(other *PnCounter) bool {
	before := c.Value()
	for peer, v := range other.positive {
		if v > c.positive[peer] {
			c.positive[peer] = v
		}
	}
	for peer, v := range other.negative {
		if v > c.negative[peer] {
			c.negative[peer] = v
		}
	}
	return c.Value() != before
}

// ToWire renders the counter to its spec wire form: positive/negative maps keyed
// by stringified peer id.
func (c *PnCounter) ToWire() map[string]any {
	positive := make(map[string]int64, len(c.positive))
	for peer, v := range c.positive {
		positive[strconv.FormatInt(peer, 10)] = v
	}
	negative := make(map[string]int64, len(c.negative))
	for peer, v := range c.negative {
		negative[strconv.FormatInt(peer, 10)] = v
	}
	return map[string]any{
		"positive": positive,
		"negative": negative,
	}
}

// Copy returns a deep copy of the counter.
func (c *PnCounter) Copy() *PnCounter { return c.Fork(c.peer) }

// Fork returns a deep copy that counts under its own peer. Two replicas that
// count under one peer lose tallies when they merge.
func (c *PnCounter) Fork(peer PeerId) *PnCounter {
	return &PnCounter{
		peer:     peer,
		positive: maps.Clone(c.positive),
		negative: maps.Clone(c.negative),
	}
}

// CellCrdt is a reactive cell whose value is resolved by merging concurrent
// writes. Backed by a Cell[T] and a pluggable merge function (LWW, MV, or
// custom). Reads are reactive; writes fold the incoming value into the current
// one via the merge function.
//
// T must be comparable because the backing Cell uses the == PartialEq guard.
type CellCrdt[T comparable] struct {
	ctx   *Context
	cell  *Source[T]
	merge func(current, incoming T) T
}

// NewCellCrdt creates a CRDT-backed cell with initial value and merge function.
func NewCellCrdt[T comparable](ctx *Context, initial T, merge func(current, incoming T) T) *CellCrdt[T] {
	return &CellCrdt[T]{
		ctx:   ctx,
		cell:  NewSource(ctx, initial),
		merge: merge,
	}
}

// Value returns the current merged value (reactive read).
func (c *CellCrdt[T]) Value() T { return c.cell.Get() }

// Write merges incoming into the current value.
func (c *CellCrdt[T]) Write(incoming T) {
	c.cell.Set(c.merge(c.cell.Peek(), incoming))
}

// Cell returns the underlying reactive cell.
func (c *CellCrdt[T]) Cell() *Source[T] { return c.cell }
