package lazily

import (
	"encoding/json"
	"fmt"
	"math/rand"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"unicode"
)

func TestDeepWalkSemTree(t *testing.T) {
	spec := TreeNodeSpec[int]{ID: "n0", Value: 1}
	for i := 1; i < walkDepth; i++ {
		spec = TreeNodeSpec[int]{ID: "n" + strconv.Itoa(i), Value: 1, Children: &TreeNodeChildren[int]{
			Values: map[string]TreeNodeSpec[int]{spec.ID: spec},
		}}
	}
	sum := func(value int, kids []int) int {
		for _, kid := range kids {
			value += kid
		}
		return value
	}
	shallowStack(t, "read, edit and read through an effect", func(t *testing.T) {
		ctx := NewContext()
		tree := BuildSemTree(ctx, spec, sum)
		var seen []int
		NewEffect(ctx, func(c *Compute) func() {
			seen = append(seen, Get(c, tree.RootHandle()))
			return nil
		})
		if err := tree.SetValue("n0", 5); err != nil {
			t.Fatal(err)
		}
		ctx.Clear()
		if got := tree.Value(); got != walkDepth+4 {
			t.Fatalf("value %d", got)
		}
		if want := []int{walkDepth, walkDepth + 4}; !reflect.DeepEqual(seen, want) {
			t.Fatalf("the effect saw %v, want %v", seen, want)
		}
	})
}

func TestDeepWalkComputedChain(t *testing.T) {
	ctx := NewContext()
	source := NewSource(ctx, 1)
	last := NewComputed(ctx, func(c *Compute) int { return Get(c, source) })
	for i := 1; i < walkDepth; i++ {
		previous := last
		last = NewComputed(ctx, func(c *Compute) int { return Get(c, previous) })
		last.Get()
	}
	source.Set(2)
	shallowStack(t, "read again after a write", func(t *testing.T) {
		if got := last.Get(); got != 2 {
			t.Fatalf("value %d", got)
		}
	})
}

func TestDeepWalkChart(t *testing.T) {
	states := map[string]any{}
	for i := 0; i < walkDepth; i++ {
		state := map[string]any{}
		if i > 0 {
			state["parent"] = "s" + strconv.Itoa(i-1)
		}
		if i < walkDepth-1 {
			state["initial"] = "s" + strconv.Itoa(i+1)
		}
		states["s"+strconv.Itoa(i)] = state
	}
	leaf := "s" + strconv.Itoa(walkDepth-1)
	states["s0"].(map[string]any)["on"] = map[string]any{"again": "s1"}
	data, err := json.Marshal(map[string]any{"initial": "s0", "states": states})
	if err != nil {
		t.Fatal(err)
	}
	shallowStack(t, "enter and re-enter", func(t *testing.T) {
		def, err := ChartDefFromJSON(data)
		if err != nil {
			t.Fatal(err)
		}
		if got := def.depth(leaf); got != walkDepth-1 {
			t.Fatalf("depth %d", got)
		}
		chart := NewStateChart(NewContext(), def)
		if !chart.Send("again", nil) || !reflect.DeepEqual(chart.ActiveLeaves(), []string{leaf}) {
			t.Fatalf("active %v", chart.ActiveLeaves())
		}
	})
}

func TestChartCyclesAreRefused(t *testing.T) {
	for name, doc := range map[string]string{
		"initial":            `{"initial":"a","states":{"a":{"initial":"b"},"b":{"parent":"a","initial":"a"}}}`,
		"initial of itself":  `{"initial":"a","states":{"a":{"initial":"a"}}}`,
		"initial by regions": `{"initial":"a","states":{"a":{"parallel":true},"b":{"parent":"a","initial":"a"}}}`,
		"parent":             `{"initial":"r","states":{"r":{},"a":{"parent":"b"},"b":{"parent":"a"}}}`,
		"parent of itself":   `{"initial":"r","states":{"r":{},"a":{"parent":"a"}}}`,
	} {
		if _, err := ChartDefFromJSON([]byte(doc)); err == nil || !strings.Contains(err.Error(), "form a cycle") {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestDeepWalkView(t *testing.T) {
	doc := func(nodes map[string]any) map[string]any {
		return map[string]any{
			"id": "v", "root": "n0", "nodes": nodes,
			"signals": map[string]any{"s": map[string]any{"initial": 1}},
		}
	}
	shallowStack(t, "nodes", func(t *testing.T) {
		nodes := map[string]any{}
		for i := 0; i < walkDepth; i++ {
			node := map[string]any{"role": "region"}
			if i < walkDepth-1 {
				node["children"] = []any{"n" + strconv.Itoa(i+1)}
			}
			nodes["n"+strconv.Itoa(i)] = node
		}
		view, err := InstallView(NewContext(), doc(nodes))
		if err != nil {
			t.Fatal(err)
		}
		layout := view.LayoutJSON()
		if len(layout) != walkDepth || layout[walkDepth-1].(map[string]any)["id"] != "n"+strconv.Itoa(walkDepth-1) {
			t.Fatalf("layout of %d nodes", len(layout))
		}
	})
	shallowStack(t, "expressions and effects", func(t *testing.T) {
		var expr any = map[string]any{"op": "ref", "args": []any{"s"}}
		var effect any = map[string]any{"op": "set", "args": []any{"s", 7}}
		for i := 0; i < walkDepth; i++ {
			expr = map[string]any{"op": "concat", "args": []any{expr}}
			effect = map[string]any{"op": "batch", "args": []any{effect}}
		}
		view, err := InstallView(NewContext(), doc(map[string]any{"n0": map[string]any{
			"role": "button", "text": expr, "effects": map[string]any{"activate": effect},
		}}))
		if err != nil {
			t.Fatal(err)
		}
		trace, err := view.DispatchJSON("n0", "activate", nil)
		if err != nil || len(trace) != 1 {
			t.Fatalf("trace %v, %v", trace, err)
		}
		if got := view.ExpressionsJSON()["n0.text"]; got != "7" {
			t.Fatalf("text %v", got)
		}
	})
}

// The library against the recursive walk it replaced, on small random inputs:
// same results, same order, same errors.
func TestDeepWalkReferenceSemTree(t *testing.T) {
	for seed := int64(0); seed < 200; seed++ {
		rng := rand.New(rand.NewSource(seed))
		below := make([][]int, 12)
		for i := 1; i < len(below); i++ {
			p := rng.Intn(i)
			below[p] = append(below[p], i)
		}
		values := make([]string, len(below))
		for i := range values {
			values[i] = strconv.Itoa(i)
		}
		var spec func(i int) TreeNodeSpec[string]
		spec = func(i int) TreeNodeSpec[string] {
			kids := &TreeNodeChildren[string]{Values: map[string]TreeNodeSpec[string]{}}
			for _, c := range below[i] {
				kids.Order = append(kids.Order, strconv.Itoa(c))
				kids.Values[strconv.Itoa(c)] = spec(c)
			}
			return TreeNodeSpec[string]{ID: strconv.Itoa(i), Value: values[i], Children: kids}
		}
		var folds, expected []string
		tree := BuildSemTree(NewContext(), spec(0), func(value string, kids []string) string {
			out := value + "(" + strings.Join(kids, " ") + ")"
			folds = append(folds, out)
			return out
		})
		cached := map[int]bool{}
		var fold func(i int) string
		fold = func(i int) string {
			kids := []string{}
			for _, c := range below[i] {
				kids = append(kids, fold(c))
			}
			out := values[i] + "(" + strings.Join(kids, " ") + ")"
			if !cached[i] {
				cached[i] = true
				expected = append(expected, out)
			}
			return out
		}
		// A read computes only what it needs, children first, left to right.
		for _, i := range []int{rng.Intn(12), rng.Intn(12), 0} {
			want := fold(i)
			if got, _ := tree.NodeValue(strconv.Itoa(i)); got != want || !reflect.DeepEqual(folds, expected) {
				t.Fatalf("seed %d: node %d = %s after %v, want %s after %v", seed, i, got, folds, want, expected)
			}
			for n := range below {
				if tree.IsCached(strconv.Itoa(n)) != cached[n] {
					t.Fatalf("seed %d: node %d cached = %v", seed, n, !cached[n])
				}
			}
		}
		edited := rng.Intn(12)
		values[edited] = "x"
		if err := tree.SetValue(strconv.Itoa(edited), "x"); err != nil {
			t.Fatal(err)
		}
		if got, want := tree.Value(), fold(0); got != want {
			t.Fatalf("seed %d: %s after an edit, want %s", seed, got, want)
		}
	}
}

func TestSemTreePanickingFoldKeepsReadersSubscribed(t *testing.T) {
	ctx := NewContext()
	spec := func(id string, value int, kids ...TreeNodeSpec[int]) TreeNodeSpec[int] {
		children := &TreeNodeChildren[int]{Values: map[string]TreeNodeSpec[int]{}}
		for _, kid := range kids {
			children.Order = append(children.Order, kid.ID)
			children.Values[kid.ID] = kid
		}
		return TreeNodeSpec[int]{ID: id, Value: value, Children: children}
	}
	tree := BuildSemTree(ctx, spec("a", 1, spec("b", 1, spec("c", -1))), func(value int, kids []int) int {
		if value < 0 {
			panic("negative")
		}
		for _, kid := range kids {
			value += kid
		}
		return value
	})
	var seen []any
	NewEffect(ctx, func(c *Compute) func() {
		defer func() {
			if r := recover(); r != nil {
				seen = append(seen, r)
			}
		}()
		seen = append(seen, Get(c, tree.RootHandle()))
		return nil
	})
	// The first value a computed gets is not a change, so only the second edit
	// wakes the effect.
	for _, value := range []int{3, 4} {
		if err := tree.SetValue("c", value); err != nil {
			t.Fatal(err)
		}
	}
	if want := []any{"negative", 6}; !reflect.DeepEqual(seen, want) {
		t.Fatalf("the effect saw %v, want %v", seen, want)
	}
}

func TestDeepWalkReferenceChart(t *testing.T) {
	for seed := int64(0); seed < 200; seed++ {
		rng := rand.New(rand.NewSource(seed))
		states := map[string]stateDef{}
		kids := map[string][]string{}
		var keys []string
		for i := 0; i < 14; i++ {
			id := "s" + strconv.Itoa(i)
			sd := stateDef{entry: []string{"in" + id}}
			if i > 0 {
				sd.parent = keys[rng.Intn(i)]
				kids[sd.parent] = append(kids[sd.parent], id)
			}
			keys = append(keys, id)
			states[id] = sd
		}
		for _, id := range keys {
			sd := states[id]
			if len(kids[id]) > 0 {
				sd.kind, sd.initial = kindCompound, kids[id][rng.Intn(len(kids[id]))]
				if rng.Intn(2) == 0 {
					sd.kind, sd.initial = kindParallel, ""
				}
			}
			states[id] = sd
		}
		def := &ChartDef{states: states, children: kids, root: "s0"}
		var enter func(id string, set map[string]struct{}, actions *[]string)
		enter = func(id string, set map[string]struct{}, actions *[]string) {
			set[id] = struct{}{}
			*actions = append(*actions, "in"+id)
			if initial := states[id].initial; initial != "" {
				enter(initial, set, actions)
			} else {
				for _, region := range kids[id] {
					enter(region, set, actions)
				}
			}
		}
		got, want := map[string]struct{}{}, map[string]struct{}{}
		var gotActions, wantActions []string
		(&StateChart{def: def}).enterSubtree("s0", got, &gotActions)
		enter("s0", want, &wantActions)
		if !reflect.DeepEqual(got, want) || !reflect.DeepEqual(gotActions, wantActions) {
			t.Fatalf("seed %d: entered %v, want %v", seed, gotActions, wantActions)
		}
		for _, anc := range keys {
			below := map[string]struct{}{}
			for id := range got {
				if def.isProperDescendant(id, anc) {
					below[id] = struct{}{}
				}
			}
			if set := def.properDescendants(got, anc); !reflect.DeepEqual(set, below) {
				t.Fatalf("seed %d: below %s: %v, want %v", seed, anc, set, below)
			}
		}
	}
}

func TestDeepWalkReferenceView(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	signals := map[string]viewValue{"n": {k: viewInt, n: 3}, "t": {k: viewStr, s: " é "}, "f": {k: viewBool}}
	ids := map[string]struct{}{"n": {}, "t": {}, "f": {}}
	ops := []string{"lit", "ref", "call", "call", "if", "eq", "concat", "concat", "trim", "nope"}
	var expr func(depth int) any
	expr = func(depth int) any {
		if depth == 0 || rng.Intn(6) == 0 {
			return []any{true, false, 1, 2, "", " a ", nil, 0.5, []any{}}[rng.Intn(9)]
		}
		op := ops[rng.Intn(len(ops))]
		args := []any{}
		if op == "ref" {
			args = append(args, []any{"n", "t", "f", "f", "gone"}[rng.Intn(5)])
		}
		if op == "call" {
			args = append(args, []any{"not", "add", "len", "event", "what"}[rng.Intn(5)])
		}
		want := map[string]int{"lit": 1, "if": 3, "eq": 2, "trim": 1}[op]
		if op == "concat" || op == "call" || rng.Intn(20) == 0 {
			want = rng.Intn(4)
		}
		for ; want > 0; want-- {
			args = append(args, expr(depth-1))
		}
		return map[string]any{"op": op, "args": args}
	}
	var effect func(depth int) any
	effect = func(depth int) any {
		switch k := rng.Intn(8); {
		case k == 0:
			return map[string]any{"op": "send", "args": []any{"E", expr(1)}}
		case k == 1:
			return map[string]any{"op": "nope", "args": []any{}}
		case k < 4 || depth == 0:
			return map[string]any{"op": "set", "args": []any{[]any{"n", "t", "gone"}[rng.Intn(3)], expr(1)}}
		}
		args := []any{}
		for n := rng.Intn(4); n > 0; n-- {
			args = append(args, effect(depth-1))
		}
		return map[string]any{"op": "batch", "args": args}
	}
	same := func(what string, input any, got, want error) {
		t.Helper()
		if fmt.Sprint(got) != fmt.Sprint(want) {
			t.Fatalf("%s %v: error %v, want %v", what, input, got, want)
		}
	}
	failed, passed := 0, 0
	for i := 0; i < 30000; i++ {
		e := expr(4)
		var gotReads, wantReads []string
		reader := func(log *[]string) viewRead {
			return func(id string) (viewValue, error) {
				*log = append(*log, id)
				value, ok := signals[id]
				if !ok {
					return viewValue{}, fmt.Errorf("unknown signal `%s`", id)
				}
				return value, nil
			}
		}
		var payload *viewValue
		if i%2 == 0 {
			payload = &viewValue{k: viewStr, s: "sent"}
		}
		got, gotErr := viewEval(e, reader(&gotReads), payload)
		want, wantErr := recursiveViewEvalArg(e, reader(&wantReads), payload)
		same("eval", e, gotErr, wantErr)
		if got != want || !reflect.DeepEqual(gotReads, wantReads) {
			t.Fatalf("eval %v = %v reading %v, want %v reading %v", e, got, gotReads, want, wantReads)
		}
		same("validate", e, viewValidate(e, ids, i%2 == 0), recursiveViewValidateArg(e, ids, i%2 == 0))
		f := effect(3)
		same("effect", f, viewValidateEffect(f, ids, i%2 == 0), recursiveViewValidateEffect(f, ids, i%2 == 0))
		if gotErr != nil {
			failed++
		} else {
			passed++
		}
	}
	if failed < 1000 || passed < 1000 {
		t.Fatalf("one-sided input: %d failed, %d passed", failed, passed)
	}
	for i := 0; i < 20000; i++ {
		nodes := map[string]*viewNode{}
		n := 1 + rng.Intn(6)
		for k := 0; k < n; k++ {
			nodes[strconv.Itoa(k)] = &viewNode{}
		}
		for k := 1; k < n+rng.Intn(2); k++ {
			parent := nodes[strconv.Itoa(rng.Intn(min(k, n)))]
			parent.children = append(parent.children, strconv.Itoa(k))
		}
		if rng.Intn(3) == 0 {
			from := nodes[strconv.Itoa(rng.Intn(n))]
			from.children = append(from.children, strconv.Itoa(rng.Intn(n+1)))
		}
		same("tree", i, viewCheckTree("0", nodes), recursiveViewCheckTree("0", nodes))
	}
}

func recursiveViewEvalExpr(expr any, read viewRead, payload *viewValue) (viewValue, error) {
	obj, err := viewMap(expr, "expression")
	if err != nil {
		return viewValue{}, err
	}
	op, _ := obj["op"].(string)
	args, _ := obj["args"].([]any)
	switch op {
	case "lit":
		if len(args) != 1 {
			return viewValue{}, fmt.Errorf("lit takes one literal")
		}
		return viewLiteral(args[0])
	case "ref":
		if len(args) != 1 {
			return viewValue{}, fmt.Errorf("ref takes one signal id")
		}
		sid, _ := args[0].(string)
		return read(sid)
	case "call":
		return recursiveViewEvalCall(args, read, payload)
	case "if":
		if len(args) != 3 {
			return viewValue{}, fmt.Errorf("if takes three arguments")
		}
		cond, err := recursiveViewEvalArg(args[0], read, payload)
		if err != nil {
			return viewValue{}, err
		}
		if cond.k != viewBool {
			return viewValue{}, fmt.Errorf("if condition must be a boolean")
		}
		if cond.b {
			return recursiveViewEvalArg(args[1], read, payload)
		}
		return recursiveViewEvalArg(args[2], read, payload)
	case "eq":
		if len(args) != 2 {
			return viewValue{}, fmt.Errorf("eq takes two arguments")
		}
		left, err := recursiveViewEvalArg(args[0], read, payload)
		if err != nil {
			return viewValue{}, err
		}
		right, err := recursiveViewEvalArg(args[1], read, payload)
		if err != nil {
			return viewValue{}, err
		}
		return viewValue{k: viewBool, b: left == right}, nil
	case "concat":
		var b strings.Builder
		for _, arg := range args {
			value, err := recursiveViewEvalArg(arg, read, payload)
			if err != nil {
				return viewValue{}, err
			}
			b.WriteString(viewStringify(value))
		}
		return viewValue{k: viewStr, s: b.String()}, nil
	case "trim":
		if len(args) != 1 {
			return viewValue{}, fmt.Errorf("trim takes one value")
		}
		value, err := recursiveViewEvalArg(args[0], read, payload)
		if err != nil {
			return viewValue{}, err
		}
		return viewValue{k: viewStr, s: strings.TrimFunc(viewStringify(value), unicode.IsSpace)}, nil
	default:
		return viewValue{}, fmt.Errorf("unknown expression op `%s`", op)
	}
}

func recursiveViewEvalCall(args []any, read viewRead, payload *viewValue) (viewValue, error) {
	if len(args) == 0 {
		return viewValue{}, fmt.Errorf("call takes a name")
	}
	name, _ := args[0].(string)
	rest := args[1:]
	switch name {
	case "event":
		if len(rest) != 0 {
			return viewValue{}, fmt.Errorf("event takes no arguments")
		}
		if payload == nil {
			return viewValue{}, fmt.Errorf("event is illegal outside an effect")
		}
		return *payload, nil
	case "not":
		if len(rest) != 1 {
			return viewValue{}, fmt.Errorf("not takes one boolean")
		}
		value, err := recursiveViewEvalArg(rest[0], read, payload)
		if err != nil {
			return viewValue{}, err
		}
		if value.k != viewBool {
			return viewValue{}, fmt.Errorf("not expects a boolean")
		}
		return viewValue{k: viewBool, b: !value.b}, nil
	case "add":
		if len(rest) < 2 {
			return viewValue{}, fmt.Errorf("add takes two or more integers")
		}
		var sum int64
		for _, arg := range rest {
			value, err := recursiveViewEvalArg(arg, read, payload)
			if err != nil {
				return viewValue{}, err
			}
			if value.k != viewInt {
				return viewValue{}, fmt.Errorf("add expects integers")
			}
			next := sum + value.n
			if (value.n > 0 && next < sum) || (value.n < 0 && next > sum) {
				return viewValue{}, fmt.Errorf("add overflow")
			}
			sum = next
		}
		return viewValue{k: viewInt, n: sum}, nil
	case "len":
		if len(rest) != 1 {
			return viewValue{}, fmt.Errorf("len takes one string")
		}
		value, err := recursiveViewEvalArg(rest[0], read, payload)
		if err != nil {
			return viewValue{}, err
		}
		if value.k != viewStr {
			return viewValue{}, fmt.Errorf("len expects a string")
		}
		return viewValue{k: viewInt, n: int64(len([]rune(value.s)))}, nil
	default:
		return viewValue{}, fmt.Errorf("unknown call `%s`", name)
	}
}

func recursiveViewEvalArg(value any, read viewRead, payload *viewValue) (viewValue, error) {
	if _, ok := value.(map[string]any); ok {
		return recursiveViewEvalExpr(value, read, payload)
	}
	return viewLiteral(value)
}

func recursiveViewValidateEffect(effect any, signals map[string]struct{}, hasChart bool) error {
	obj, err := viewMap(effect, "effect")
	if err != nil {
		return err
	}
	if err := viewAllow(obj, "effect", "op", "args"); err != nil {
		return err
	}
	op, _ := obj["op"].(string)
	if _, ok := viewEffOps[op]; !ok {
		return fmt.Errorf("unknown effect op `%s`", op)
	}
	args, ok := obj["args"].([]any)
	if !ok {
		return fmt.Errorf("effect args must be an array")
	}
	switch op {
	case "set":
		if len(args) != 2 {
			return fmt.Errorf("set takes a signal id and a value")
		}
		sid, ok := args[0].(string)
		if !ok {
			return fmt.Errorf("set signal id must be a string")
		}
		if _, ok := signals[sid]; !ok {
			return fmt.Errorf("unknown signal `%s`", sid)
		}
		return recursiveViewValidateArg(args[1], signals, true)
	case "send":
		if !hasChart {
			return fmt.Errorf("send requires a chart")
		}
		if (len(args) != 1 && len(args) != 2) || !isString(args[0]) {
			return fmt.Errorf("send takes an event name and an optional payload")
		}
		if len(args) == 2 {
			return recursiveViewValidateArg(args[1], signals, true)
		}
		return nil
	case "batch":
		if len(args) == 0 {
			return fmt.Errorf("batch takes one or more effects")
		}
		for _, nested := range args {
			if err := recursiveViewValidateEffect(nested, signals, hasChart); err != nil {
				return err
			}
		}
		return nil
	default:
		return fmt.Errorf("unknown effect op `%s`", op)
	}
}

func recursiveViewValidateArg(value any, signals map[string]struct{}, inEffect bool) error {
	if _, ok := value.(map[string]any); ok {
		return recursiveViewValidateExpr(value, signals, inEffect)
	}
	_, err := viewLiteral(value)
	return err
}

func recursiveViewValidateExpr(expr any, signals map[string]struct{}, inEffect bool) error {
	obj, err := viewMap(expr, "expression")
	if err != nil {
		return err
	}
	if err := viewAllow(obj, "expression", "op", "args"); err != nil {
		return err
	}
	op, _ := obj["op"].(string)
	if _, ok := viewExprOps[op]; !ok {
		return fmt.Errorf("unknown expression op `%s`", op)
	}
	args, ok := obj["args"].([]any)
	if !ok {
		return fmt.Errorf("expression args must be an array")
	}
	switch op {
	case "lit":
		if len(args) != 1 {
			return fmt.Errorf("lit takes one literal")
		}
		_, err := viewLiteral(args[0])
		return err
	case "ref":
		if len(args) != 1 || !isString(args[0]) {
			return fmt.Errorf("ref takes one signal id")
		}
		if _, ok := signals[args[0].(string)]; !ok {
			return fmt.Errorf("unknown signal `%s`", args[0])
		}
		return nil
	case "call":
		return recursiveViewValidateCall(args, signals, inEffect)
	case "if":
		if len(args) != 3 {
			return fmt.Errorf("if takes three arguments")
		}
	case "eq":
		if len(args) != 2 {
			return fmt.Errorf("eq takes two arguments")
		}
	case "concat":
	case "trim":
		if len(args) != 1 {
			return fmt.Errorf("trim takes one value")
		}
	}
	if op == "call" {
		return nil
	}
	for _, arg := range args {
		if err := recursiveViewValidateArg(arg, signals, inEffect); err != nil {
			return err
		}
	}
	return nil
}

func recursiveViewValidateCall(args []any, signals map[string]struct{}, inEffect bool) error {
	if len(args) == 0 || !isString(args[0]) {
		return fmt.Errorf("call takes a name")
	}
	name := args[0].(string)
	if _, ok := viewCalls[name]; !ok {
		return fmt.Errorf("unknown call `%s`", name)
	}
	rest := args[1:]
	switch name {
	case "event":
		if len(rest) != 0 {
			return fmt.Errorf("event takes no arguments")
		}
		if !inEffect {
			return fmt.Errorf("event is illegal outside an effect")
		}
		return nil
	case "not":
		if len(rest) != 1 {
			return fmt.Errorf("not takes one boolean")
		}
	case "add":
		if len(rest) < 2 {
			return fmt.Errorf("add takes two or more integers")
		}
	case "len":
		if len(rest) != 1 {
			return fmt.Errorf("len takes one string")
		}
	}
	for _, arg := range rest {
		if err := recursiveViewValidateArg(arg, signals, inEffect); err != nil {
			return err
		}
	}
	return nil
}

func recursiveViewCheckTree(root string, nodes map[string]*viewNode) error {
	stack := map[string]struct{}{}
	done := map[string]struct{}{}
	var walk func(string) error
	walk = func(id string) error {
		if _, ok := stack[id]; ok {
			return fmt.Errorf("children cycle at `%s`", id)
		}
		if _, ok := done[id]; ok {
			return fmt.Errorf("node `%s` has more than one parent", id)
		}
		stack[id] = struct{}{}
		for _, child := range nodes[id].children {
			if _, ok := nodes[child]; !ok {
				return fmt.Errorf("children name unknown node `%s`", child)
			}
			if err := walk(child); err != nil {
				return err
			}
		}
		delete(stack, id)
		done[id] = struct{}{}
		return nil
	}
	if err := walk(root); err != nil {
		return err
	}
	if len(done) != len(nodes) {
		return fmt.Errorf("a node is not reachable from root")
	}
	return nil
}
