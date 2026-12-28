package lazily

import (
	"errors"
	"fmt"
	"math"
	"math/rand"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"testing"
)

const replayWalkDepth = 200000

type replayDepthNode struct {
	Value int
	Next  *replayDepthNode
}

type replayDepthPointer *replayDepthPointer

type replayDepthNamed *int

type replayDepthPrinter struct{ Below any }

func (replayDepthPrinter) String() string { return "printed" }

type replayDepthMixed struct {
	V    any
	note any
}

// replayDepthChains nests one value depth times, per kind of container, next to
// the bytes it must encode to.
func replayDepthChains(depth int) map[string]struct {
	value any
	want  string
} {
	type chain = struct {
		value any
		want  string
	}
	// encoded wraps `i1:1` depth times: tag, length, before, inner, after.
	encoded := func(tag, before, after string) string {
		size := len("i1:1")
		heads := make([]string, depth)
		for i := range heads {
			size += len(before) + len(after)
			heads[depth-1-i] = tag + strconv.Itoa(size) + ":" + before
			size += len(tag) + len(strconv.Itoa(size)) + 1
		}
		return strings.Join(heads, "") + "i1:1" + strings.Repeat(after, depth)
	}
	chains := map[string]chain{}
	add := func(name, tag, before, after string, wrap func(any) any) {
		value := any(1)
		for i := 0; i < depth; i++ {
			value = wrap(value)
		}
		chains[name] = chain{value, encoded(tag, before, after)}
	}
	add("slices", "l", "", "i1:2", func(v any) any { return []any{v, 2} })
	add("arrays", "l", "i1:2", "", func(v any) any { return [2]any{2, v} })
	add("maps", "m", "s4:next", "s5:valuei1:1", func(v any) any { return map[string]any{"value": 1, "next": v} })
	add("sets", "t", "i1:0", "", func(v any) any { return ReplaySet{v, 0, 0} })
	add("structs", "d", "s23:lazily.replayDepthMixeds1:V", "", func(v any) any { return replayDepthMixed{V: v} })
	add("pointers", "l", "", "", func(v any) any { return &[]any{v} })

	list := &replayDepthNode{Value: 1}
	for i := 1; i < depth; i++ {
		list = &replayDepthNode{Value: 1, Next: list}
	}
	const node = "s22:lazily.replayDepthNodes5:Valuei1:1s4:Next"
	size, heads := len(node)+len("n0:"), make([]string, depth)
	for i := range heads {
		heads[depth-1-i] = "d" + strconv.Itoa(size) + ":" + node
		size += 2 + len(strconv.Itoa(size)) + len(node)
	}
	chains["linked list"] = chain{list, strings.Join(heads, "") + "n0:"}

	var pointer replayDepthPointer
	for i := 0; i < depth; i++ {
		inner := pointer
		pointer = &inner
	}
	chains["pointers only"] = chain{pointer, "n0:"}
	return chains
}

func TestDeepWalkReplayEncoding(t *testing.T) {
	for _, depth := range []int{20000, replayWalkDepth} {
		for name, chain := range replayDepthChains(depth) {
			shallowStack(t, fmt.Sprintf("%s/%d", name, depth), func(t *testing.T) {
				got, err := ReplayCanonicalBytes(chain.value)
				if err != nil {
					t.Fatal(err)
				}
				if string(got) != chain.want {
					t.Fatalf("%d bytes, want %d", len(got), len(chain.want))
				}
			})
		}
	}
}

func TestDeepWalkReplayComparesEqualSetMembers(t *testing.T) {
	member := func(last int) any {
		value := any(last)
		for i := 0; i < replayWalkDepth; i++ {
			value = []any{value}
		}
		return value
	}
	shallowStack(t, "members", func(t *testing.T) {
		encode := func(value any) string {
			got, err := ReplayCanonicalBytes(value)
			if err != nil {
				t.Fatal(err)
			}
			return string(got)
		}
		one, two := encode(member(1)), encode(member(2))
		want := "t" + strconv.Itoa(len(one)+len(two)) + ":" + one + two
		if encode(ReplaySet{member(2), member(1), member(2)}) != want {
			t.Fatal("the members are not sorted and unique")
		}
	})
}

func TestDeepWalkReplayError(t *testing.T) {
	value := any(make(chan int))
	for i := 0; i < replayWalkDepth; i++ {
		value = []any{value}
	}
	key := any(1)
	for i := 0; i < replayWalkDepth; i++ {
		key = [1]any{key}
	}
	shallowStack(t, "path", func(t *testing.T) {
		_, err := ReplayCanonicalBytes(value)
		var refused *ReplayEncodingError
		if !errors.As(err, &refused) || refused.TypeName != "chan int" ||
			refused.Path != "value"+strings.Repeat("[0]", replayWalkDepth) {
			t.Fatal("the error does not name the channel and where it is")
		}
	})
	// The runtime hashes a map key with one call per level.
	limitedStack(t, 128<<20, "path through a deep key", func(t *testing.T) {
		_, err := ReplayCanonicalBytes(map[any]any{key: make(chan int)})
		var refused *ReplayEncodingError
		if !errors.As(err, &refused) || refused.Path != "value[[1]interface {} nested deeper than 10000 levels]" {
			t.Fatalf("%.200v", err)
		}
	})
}

func TestReplayPreviewOfDeepValues(t *testing.T) {
	shallow, deep := replayDepthChains(200), replayDepthChains(replayWalkDepth)
	for name, chain := range deep {
		if name == "linked list" || name == "pointers only" || name == "pointers" {
			continue // fmt prints an inner pointer as an address
		}
		shallowStack(t, name, func(t *testing.T) {
			want := fmt.Sprintf("%v", shallow[name].value)[:replayPreviewLimit-1] + "…"
			if got := replayPreview(chain.value); got != want {
				t.Fatalf("%s, want %s", got, want)
			}
		})
	}
	shallowStack(t, "what cannot be cut", func(t *testing.T) {
		got := replayPreview(replayDepthMixed{V: 1, note: deep["slices"].value})
		if want := "lazily.replayDepthMixed nested deeper than 10000 levels"; got != want {
			t.Fatal(got)
		}
		if got := replayPreview(replayDepthPrinter{deep["slices"].value}); got != "printed" {
			t.Fatal(got)
		}
	})
	if got := replayPreview(nil); got != "<nil>" {
		t.Fatal(got)
	}
}

func TestReplayHarnessReportsADeepDivergence(t *testing.T) {
	deep := replayDepthChains(replayWalkDepth)["maps"].value
	log := replayTestLog(t, 1)
	shallowStack(t, "verify", func(t *testing.T) {
		value := any(1)
		harness := replayTestHarness(t, func() ReplayGraph { return replayDepthGraph{&value} })
		fingerprint, err := harness.Record(log)
		if err != nil {
			t.Fatal(err)
		}
		value = deep
		var diverged *ReplayDivergenceError
		if _, err := harness.Verify(log, fingerprint); !errors.As(err, &diverged) ||
			!strings.HasPrefix(diverged.First().Preview, "map[next:map[next:") {
			t.Fatalf("%v", err)
		}
	})
}

type replayDepthGraph struct{ value *any }

func (replayDepthGraph) Apply(ReplayEvent)         {}
func (g replayDepthGraph) Observe() map[string]any { return map[string]any{"deep": *g.value} }

func replayCycles() map[string]any {
	slice := []any{1, nil}
	slice[1] = slice
	mapping := map[string]any{}
	mapping["self"] = mapping
	list := &replayDepthNode{}
	list.Next = &replayDepthNode{Next: list}
	var pointer replayDepthPointer
	pointer = &pointer
	set := ReplaySet{nil}
	set[0] = set
	return map[string]any{"slice": slice, "map": mapping, "struct": list, "pointer": pointer, "set": set}
}

func TestReplayRefusesAValueThatContainsItself(t *testing.T) {
	want := map[string][2]string{
		"slice":   {"value[1]", "cyclic []interface {}"},
		"map":     {"value[self]", "cyclic map[string]interface {}"},
		"struct":  {"value.Next.Next", "cyclic *lazily.replayDepthNode"},
		"pointer": {"value", "cyclic lazily.replayDepthPointer"},
		"set":     {"value{}", "cyclic lazily.ReplaySet"},
	}
	for name, value := range replayCycles() {
		shallowStack(t, name, func(t *testing.T) {
			_, err := ReplayCanonicalBytes(value)
			var refused *ReplayEncodingError
			if !errors.As(err, &refused) || refused.Path != want[name][0] || refused.TypeName != want[name][1] {
				t.Fatalf("encode: %v", err)
			}
			if _, err := freezeSimValue(value); !errors.Is(err, ErrSimulation) || !strings.Contains(err.Error(), "contains itself") {
				t.Fatalf("copy: %v", err)
			}
		})
	}
	// The same value twice, side by side or around an empty tail, is no cycle.
	shared := []any{1}
	tail := []any{nil, 2}
	tail[0] = tail[:0]
	for _, value := range []any{[]any{shared, shared, &shared, &shared}, tail} {
		if _, err := ReplayCanonicalBytes(value); err != nil {
			t.Error(err)
		}
		if _, err := freezeSimValue(value); err != nil {
			t.Error(err)
		}
	}
}

func TestDeepWalkSimClone(t *testing.T) {
	for _, depth := range []int{20000, replayWalkDepth} {
		for name, chain := range replayDepthChains(depth) {
			if name == "structs" {
				continue // has a field that cannot be copied
			}
			shallowStack(t, fmt.Sprintf("%s/%d", name, depth), func(t *testing.T) {
				frozen, err := freezeSimValue(chain.value)
				if err != nil {
					t.Fatal(err)
				}
				if reflect.TypeOf(frozen) != reflect.TypeOf(chain.value) {
					t.Fatalf("copied to a %T", frozen)
				}
				got, err := ReplayCanonicalBytes(frozen)
				if err != nil || string(got) != chain.want {
					t.Fatalf("the copy differs: %v", err)
				}
			})
		}
	}
	shallowStack(t, "independent to the last level", func(t *testing.T) {
		original := &replayDepthNode{Value: 1}
		last := original
		for i := 1; i < replayWalkDepth; i++ {
			last.Next = &replayDepthNode{Value: 1}
			last = last.Next
		}
		frozen, err := freezeSimValue(original)
		if err != nil {
			t.Fatal(err)
		}
		last.Value = 2
		copied, levels := frozen.(*replayDepthNode), 1
		for ; copied.Next != nil; levels++ {
			copied = copied.Next
		}
		if levels != replayWalkDepth || copied.Value != 1 {
			t.Fatalf("level %d holds %d", levels, copied.Value)
		}
	})
}

func TestDeepWalkSimWorld(t *testing.T) {
	payload := replayDepthChains(replayWalkDepth)["maps"].value
	cyclic := replayCycles()["map"]
	shallowStack(t, "schedule, step and replay", func(t *testing.T) {
		world := NewSimWorld(mustSimTestSeed(t))
		if err := world.RegisterActor("worker", SimActorFuncs{
			DecideFunc: func(SimAction) (SimDecision, error) { return SimDecision{Accepted: true}, nil },
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := world.Schedule(0, simTestAction("cyclic", "worker", cyclic)); !errors.Is(err, ErrSimulation) {
			t.Fatalf("a payload that contains itself: %v", err)
		}
		if _, err := world.Schedule(0, simTestAction("deep", "worker", payload)); err != nil {
			t.Fatal(err)
		}
		if _, err := world.Step(); err != nil {
			t.Fatal(err)
		}
		if log, err := world.ReplayLog(); err != nil || log.Len() != 1 {
			t.Fatalf("log %v, %v", log, err)
		}
	})
}

func TestSimCloneKeepsANamedPointerType(t *testing.T) {
	value := 1
	frozen, err := freezeSimValue([]any{replayDepthNamed(&value)})
	if err != nil {
		t.Fatal(err)
	}
	if copied, ok := frozen.([]any)[0].(replayDepthNamed); !ok || copied == &value || *copied != 1 {
		t.Fatalf("copied to a %T", frozen.([]any)[0])
	}
}

// ---------------------------------------------------------------------------
// The library against the recursive walks it replaced, on small random values.
// ---------------------------------------------------------------------------

func referenceReplayBytes(v reflect.Value, path string) (string, error) {
	frame := func(tag, body string) (string, error) {
		return tag + strconv.Itoa(len(body)) + ":" + body, nil
	}
	if !v.IsValid() {
		return "n0:", nil
	}
	switch v.Kind() {
	case reflect.Interface, reflect.Pointer:
		return referenceReplayBytes(v.Elem(), path)
	case reflect.Bool:
		if v.Bool() {
			return "b1:1", nil
		}
		return "b1:0", nil
	case reflect.Int, reflect.Int8, reflect.Int64:
		return frame("i", strconv.FormatInt(v.Int(), 10))
	case reflect.Uint8, reflect.Uint64:
		return frame("i", strconv.FormatUint(v.Uint(), 10))
	case reflect.Float32, reflect.Float64:
		return frame("f", fmt.Sprintf("%016x", math.Float64bits(v.Float())))
	case reflect.String:
		return frame("s", v.String())
	case reflect.Slice, reflect.Array:
		if v.Type().Elem().Kind() == reflect.Uint8 {
			body := make([]byte, v.Len())
			reflect.Copy(reflect.ValueOf(body), v)
			return frame("y", string(body))
		}
		set := v.Type() == reflect.TypeOf(ReplaySet(nil))
		var members []string
		seen := map[string]bool{}
		for i := 0; i < v.Len(); i++ {
			at := fmt.Sprintf("%s[%d]", path, i)
			if set {
				at = path + "{}"
			}
			member, err := referenceReplayBytes(v.Index(i), at)
			if err != nil {
				return "", err
			}
			if !set || !seen[member] {
				members = append(members, member)
			}
			seen[member] = true
		}
		if set {
			sort.Strings(members)
			return frame("t", strings.Join(members, ""))
		}
		return frame("l", strings.Join(members, ""))
	case reflect.Map:
		var entries []string
		for iter := v.MapRange(); iter.Next(); {
			key, err := referenceReplayBytes(iter.Key(), path+"[key]")
			if err != nil {
				return "", err
			}
			value, err := referenceReplayBytes(iter.Value(), fmt.Sprintf("%s[%v]", path, iter.Key()))
			if err != nil {
				return "", err
			}
			entries = append(entries, key+value)
		}
		sort.Strings(entries)
		return frame("m", strings.Join(entries, ""))
	case reflect.Struct:
		body, _ := frame("s", v.Type().String())
		exported := false
		for i := 0; i < v.NumField(); i++ {
			field := v.Type().Field(i)
			if !field.IsExported() {
				continue
			}
			exported = true
			name, _ := frame("s", field.Name)
			value, err := referenceReplayBytes(v.Field(i), path+"."+field.Name)
			if err != nil {
				return "", err
			}
			body += name + value
		}
		if exported {
			return frame("d", body)
		}
	}
	return "", &ReplayEncodingError{Path: path, TypeName: v.Type().String()}
}

type replayDepthRecord struct {
	A    any
	B    map[string]any
	c    int
	D    [2]any
	E    *replayDepthRecord
	Tail []replayDepthRecord
}

type replayDepthOpen struct {
	A any
	B []any
}

type replayDepthHidden struct{ hidden int }

// randomReplayValue has maps of one entry when bad, so that the first error does
// not depend on the order of a map.
func randomReplayValue(rng *rand.Rand, levels int, bad bool) any {
	kind := rng.Intn(24)
	if levels == 0 {
		kind = rng.Intn(13)
	}
	below := func() any { return randomReplayValue(rng, levels-1, bad) }
	list := func() []any {
		out := make([]any, rng.Intn(5))
		for i := range out {
			out[i] = below()
		}
		return out
	}
	entries := rng.Intn(5)
	if bad {
		entries = rng.Intn(2)
	}
	switch kind {
	case 0:
		return nil
	case 1:
		return rng.Intn(2) == 0
	case 2:
		return rng.Intn(12) - 1
	case 3:
		return uint64(rng.Intn(12))
	case 4:
		return []float64{0, math.Copysign(0, -1), 1, math.NaN()}[rng.Intn(4)]
	case 5, 6:
		return strings.Repeat("a", rng.Intn(12))
	case 7:
		return []byte(strings.Repeat("b", rng.Intn(3)))
	case 8:
		return [2]byte{1, byte(rng.Intn(2))}
	case 9:
		return (*replayDepthNode)(nil)
	case 10:
		return map[string]any(nil)
	case 11:
		if bad {
			return make(chan int)
		}
		return int8(1)
	case 12:
		if bad {
			return replayDepthHidden{1}
		}
		return float32(1)
	case 13, 14:
		return list()
	case 15, 16:
		return ReplaySet(list())
	case 17, 18:
		out := map[string]any{}
		for i := 0; i < entries; i++ {
			out[strings.Repeat("k", rng.Intn(12))] = below()
		}
		return out
	case 19:
		// Keys of different Go types can encode to the same bytes.
		out := map[any]any{}
		for i := 0; i < entries; i++ {
			key := []any{rng.Intn(2), uint64(rng.Intn(2)), "k", [1]any{rng.Intn(2)}, 1.5}[rng.Intn(5)]
			if bad && rng.Intn(4) == 0 {
				key = make(chan int)
			}
			out[key] = below()
		}
		return out
	case 20:
		value := below()
		return &value
	case 21:
		return [2]any{below(), below()}
	case 22:
		return replayDepthOpen{A: below(), B: list()}
	}
	record := replayDepthRecord{A: below(), c: 1, D: [2]any{below(), 1}}
	if rng.Intn(2) == 0 {
		record.E = &replayDepthRecord{A: below()}
		record.Tail = []replayDepthRecord{{A: below()}}
	}
	return record
}

func TestReplayEncodingReference(t *testing.T) {
	refused := 0
	for seed := int64(0); seed < 20000; seed++ {
		value := randomReplayValue(rand.New(rand.NewSource(seed)), 5, seed%4 == 0)
		want, wantErr := referenceReplayBytes(reflect.ValueOf(value), "value")
		got, err := ReplayCanonicalBytes(value)
		if string(got) != want || !reflect.DeepEqual(err, wantErr) {
			t.Fatalf("seed %d: %q, %v, want %q, %v", seed, got, err, want, wantErr)
		}
		if err != nil {
			refused++
		}
	}
	if refused < 500 {
		t.Fatalf("only %d values were refused", refused)
	}
}

func referenceSimClone(src reflect.Value) (reflect.Value, error) {
	if !src.IsValid() {
		return src, nil
	}
	dst := reflect.New(src.Type()).Elem()
	switch src.Kind() {
	case reflect.Interface, reflect.Pointer, reflect.Slice, reflect.Map:
		if src.IsNil() {
			return dst, nil
		}
	}
	set := func(to, from reflect.Value) error {
		value, err := referenceSimClone(from)
		if err == nil {
			to.Set(value)
		}
		return err
	}
	switch src.Kind() {
	case reflect.Interface:
		return dst, set(dst, src.Elem())
	case reflect.Pointer:
		dst.Set(reflect.New(src.Type().Elem()))
		return dst, set(dst.Elem(), src.Elem())
	case reflect.Slice, reflect.Array:
		if src.Kind() == reflect.Slice {
			dst.Set(reflect.MakeSlice(src.Type(), src.Len(), src.Len()))
		}
		for i := 0; i < src.Len(); i++ {
			if err := set(dst.Index(i), src.Index(i)); err != nil {
				return dst, err
			}
		}
	case reflect.Map:
		dst.Set(reflect.MakeMap(src.Type()))
		for iter := src.MapRange(); iter.Next(); {
			key, err := referenceSimClone(iter.Key())
			if err != nil {
				return dst, err
			}
			value, err := referenceSimClone(iter.Value())
			if err != nil {
				return dst, err
			}
			dst.SetMapIndex(key, value)
		}
	case reflect.Struct:
		for i := 0; i < src.NumField(); i++ {
			if !dst.Field(i).CanSet() {
				return dst, simErrorf("payload type %s has inaccessible fields", src.Type())
			}
			if err := set(dst.Field(i), src.Field(i)); err != nil {
				return dst, err
			}
		}
	default:
		return src, nil
	}
	return dst, nil
}

func TestSimCloneReference(t *testing.T) {
	copied := 0
	for seed := int64(0); seed < 20000; seed++ {
		value := randomReplayValue(rand.New(rand.NewSource(seed)), 5, true)
		want, wantErr := referenceSimClone(reflect.ValueOf(value))
		got, err := freezeSimValue(value)
		if fmt.Sprint(err) != fmt.Sprint(wantErr) {
			t.Fatalf("seed %d: %v, want %v", seed, err, wantErr)
		}
		if err != nil || !want.IsValid() {
			continue
		}
		if again, _ := referenceSimClone(reflect.ValueOf(value)); !reflect.DeepEqual(again.Interface(), want.Interface()) {
			continue // holds a NaN, which differs from itself
		}
		copied++
		if !reflect.DeepEqual(got, want.Interface()) {
			t.Fatalf("seed %d: %#v, want %#v", seed, got, want)
		}
	}
	if copied < 5000 {
		t.Fatalf("only %d values were copied", copied)
	}
}

func BenchmarkReplayCanonicalBytes(b *testing.B) {
	flat := make([]any, 1000)
	for i := range flat {
		flat[i] = i
	}
	for name, value := range map[string]any{
		"payload": map[string]any{"id": "a", "count": 3, "tags": []any{"x", "y"}},
		"flat":    flat,
		"deep":    replayDepthChains(1000)["maps"].value,
	} {
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				if _, err := ReplayCanonicalBytes(value); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
