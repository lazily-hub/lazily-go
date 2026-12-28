package lazily

import (
	"reflect"
	"sort"
	"testing"
)

// registerReplica is one register of the kind that a scenario names.
type registerReplica interface {
	fork(peer PeerId) registerReplica
	apply(t *testing.T, step map[string]any)
	// merge returns whether the observed value changed.
	merge(other registerReplica) bool
}

type lwwReplica struct{ *LwwRegister[string] }

func (r lwwReplica) fork(PeerId) registerReplica { return lwwReplica{r.Copy()} }

func (r lwwReplica) apply(t *testing.T, step map[string]any) {
	if step["op"] != "set" {
		t.Fatalf("lww: unknown op %v", step["op"])
	}
	r.Set(jsStr(step["value"]), registerStamp(step))
}

func (r lwwReplica) merge(other registerReplica) bool {
	return r.MergeFrom(other.(lwwReplica).LwwRegister)
}

type mvReplica struct{ *MvRegister[string] }

func (r mvReplica) fork(PeerId) registerReplica { return mvReplica{r.Copy()} }

func (r mvReplica) apply(t *testing.T, step map[string]any) {
	if step["op"] != "set" {
		t.Fatalf("mv: unknown op %v", step["op"])
	}
	// The fixture gives no time: a write comes after all that it observed.
	observed := r.ObservedStamps()
	wall := int64(0)
	for s := range observed {
		wall = max(wall, s.WallTime)
	}
	r.Write(jsStr(step["value"]), NewHlcStamp(wall+1, 0, PeerId(jsInt(step["peer"]))), observed)
}

func (r mvReplica) merge(other registerReplica) bool {
	return r.Merge(other.(mvReplica).MvRegister)
}

type counterReplica struct{ *PnCounter }

func (r counterReplica) fork(peer PeerId) registerReplica { return counterReplica{r.Fork(peer)} }

func (r counterReplica) apply(t *testing.T, step map[string]any) {
	if peer := PeerId(jsInt(step["peer"])); peer != r.Peer() {
		t.Fatalf("pncounter: peer %d writes on the replica of peer %d", peer, r.Peer())
	}
	amount := int64(jsInt(step["amount"]))
	switch step["op"] {
	case "incr":
		r.IncrementBy(amount)
	case "decr":
		r.DecrementBy(amount)
	default:
		t.Fatalf("pncounter: unknown op %v", step["op"])
	}
}

func (r counterReplica) merge(other registerReplica) bool {
	return r.Merge(other.(counterReplica).PnCounter)
}

func registerStamp(at map[string]any) HlcStamp {
	return NewHlcStamp(int64(jsInt(at["wall"])), int64(jsInt(at["logical"])), PeerId(jsInt(at["peer"])))
}

func newRegisterReplica(t *testing.T, kind string, seed map[string]any) registerReplica {
	switch kind {
	case "lww":
		return lwwReplica{NewLwwRegister(jsStr(seed["value"]), registerStamp(seed))}
	case "mv":
		return mvReplica{NewMvRegister[string]()}
	case "pncounter":
		return counterReplica{NewPnCounter(PeerId(jsInt(seed["peer"])))}
	}
	t.Fatalf("unknown register kind %q", kind)
	return nil
}

func TestCollectionsRegistersConvergence(t *testing.T) {
	name := "registers_convergence.json"
	fixture, ok := loadCollectionFixture(t, name)
	if !ok {
		return
	}
	consumeFixtureKeys(t, name, fixture, "scenarios")
	excuseKey(t, fixture, "scenarios", "replay input: each scenario's own expect block is asserted in the subtest below")
	for _, sv := range scenarioViews("collections/"+name, jsList(fixture["scenarios"])) {
		t.Run(sv.Label(), func(t *testing.T) {
			scenario := sv.Map()
			consumeKeys(t, name+" scenario", scenario, "id", "name", "register", "seed", "steps", "expect")
			excuseKeys(t, scenario, "identity: `id` is the key in the replay ledger and `name` is its prose label", "id", "name")
			excuseKeys(t, scenario, "replay input: builds the replicas and drives the ops; what they produce is asserted through the expect block",
				"register", "seed", "steps")
			excuseKey(t, scenario, "expect", "container: asserted key by key in checkRegisterExpect")

			replicas := map[string]registerReplica{
				"a": newRegisterReplica(t, jsStr(scenario["register"]), jsMap(scenario["seed"])),
			}
			replica := func(name any) registerReplica {
				r := replicas[jsStr(name)]
				if r == nil {
					t.Fatalf("the scenario never created replica %q", name)
				}
				return r
			}
			var changed any // what the last merge returned
			for _, rawStep := range jsList(scenario["steps"]) {
				step := jsMap(rawStep)
				if fork, ok := step["fork"]; ok {
					replicas[jsStr(fork)] = replica("a").fork(PeerId(jsInt(step["peer"])))
				} else if merge := jsMap(step["merge"]); merge != nil {
					changed = replica(merge["into"]).merge(replica(merge["from"]))
				} else {
					replica(step["on"]).apply(t, step)
				}
			}
			checkRegisterExpect(t, replica, changed, jsMap(scenario["expect"]))
		})
	}
}

func checkRegisterExpect(t *testing.T, replica func(name any) registerReplica, changed any, expect map[string]any) {
	consumeKeys(t, "registers_convergence.json scenario expect", expect,
		"value_on", "values_on", "stamp_on", "changed", "note")
	if _, stated := expect["value_on"]; stated {
		assertKeyEach(t, expect, "value_on", func(name string, want any) {
			var got any
			switch r := replica(name).(type) {
			case lwwReplica:
				got = r.Value
			case counterReplica:
				got = float64(r.Value())
			}
			if got != want {
				t.Errorf("value_on %s = %v, want %v", name, got, want)
			}
		})
	}
	if _, stated := expect["values_on"]; stated {
		assertKeyEach(t, expect, "values_on", func(name string, want any) {
			// A set: the corpus does not pin an order.
			got, wantValues := replica(name).(mvReplica).Values(), jsStrList(want)
			sort.Strings(got)
			sort.Strings(wantValues)
			if !reflect.DeepEqual(got, wantValues) {
				t.Errorf("values_on %s = %v, want %v", name, got, wantValues)
			}
		})
	}
	if _, stated := expect["stamp_on"]; stated {
		assertKeyEach(t, expect, "stamp_on", func(name string, want any) {
			s := replica(name).(lwwReplica).Stamp
			got := map[string]any{"wall": float64(s.WallTime), "logical": float64(s.Logical), "peer": float64(s.Peer)}
			if !reflect.DeepEqual(got, want) {
				t.Errorf("stamp_on %s = %v, want %v", name, got, want)
			}
		})
	}
	if _, stated := expect["changed"]; stated {
		assertKey(t, expect, "changed", changed)
	}
}

func TestMvRegisterReplacedValueDoesNotReturn(t *testing.T) {
	a := NewMvRegister[string]()
	a.Write("old", NewHlcStamp(1, 0, 1), nil)
	b := a.Copy()
	a.Write("new", NewHlcStamp(2, 0, 1), a.ObservedStamps())
	a.Merge(b)
	if got := a.Values(); !reflect.DeepEqual(got, []string{"new"}) {
		t.Fatalf("the replaced value came back: %v", got)
	}
	b.Merge(a)
	if got := b.Values(); !reflect.DeepEqual(got, []string{"new"}) {
		t.Fatalf("the replaced value stayed: %v", got)
	}
}

func TestMvRegisterWriteKeepsWhatItDidNotObserve(t *testing.T) {
	first := NewHlcStamp(1, 0, 1)
	r := NewMvRegister[string]()
	r.Write("a", first, nil)
	r.Write("b", NewHlcStamp(1, 0, 2), nil)
	r.Write("c", NewHlcStamp(2, 0, 1), map[HlcStamp]struct{}{first: {}})
	if got := r.Values(); !reflect.DeepEqual(got, []string{"b", "c"}) {
		t.Fatalf("values = %v, want [b c]", got)
	}
}

func TestMvRegisterMergeTakesSeveralValuesOfOnePeer(t *testing.T) {
	a, b := NewMvRegister[string](), NewMvRegister[string]()
	b.Write("x", NewHlcStamp(1, 0, 2), nil)
	b.Write("y", NewHlcStamp(2, 0, 2), nil)
	if !a.Merge(b) || a.Merge(b) {
		t.Fatal("the first merge must report a change and the second none")
	}
	if got := a.Values(); !reflect.DeepEqual(got, []string{"x", "y"}) {
		t.Fatalf("values = %v, want [x y]", got)
	}
}

func TestCellCrdtLosingWriteWakesNobody(t *testing.T) {
	ctx := NewContext()
	cell := NewCellCrdt(ctx, 5, func(current, incoming int) int { return max(current, incoming) })
	runs := 0
	NewEffect(ctx, func(c *Compute) func() {
		Get(c, cell.Cell())
		runs++
		return nil
	})
	cell.Write(3)
	if cell.Value() != 5 || runs != 1 {
		t.Fatalf("value %d after %d runs, want 5 after 1", cell.Value(), runs)
	}
	cell.Write(8)
	if cell.Value() != 8 || runs != 2 {
		t.Fatalf("value %d after %d runs, want 8 after 2", cell.Value(), runs)
	}
}
