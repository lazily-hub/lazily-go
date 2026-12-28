package lazily

import (
	"context"
	"fmt"
	"math/rand"
	"testing"
	"time"
)

// A computed must equal a plain recomputation after every write, whatever its
// dependencies did to each other while they were refreshed. Refreshing one
// dependency can also refresh another one, which is then found clean although
// its value has changed.

// glitchGraph is a DAG of computeds over sources. Node i reads the nodes in
// reads[i], all of them before i, in that order. The first sources nodes are
// the sources.
type glitchGraph struct {
	sources int
	reads   [][]int
	modulus []int
	// observed is told about every value that a compute function reads from a
	// synchronous context.
	observed func(node, value int)
}

func (g *glitchGraph) values(sources []int) []int {
	values := append([]int{}, sources...)
	for i := g.sources; i < len(g.reads); i++ {
		sum := 0
		for _, r := range g.reads[i] {
			sum += values[r]
		}
		values = append(values, sum%g.modulus[i])
	}
	return values
}

func randomGlitchGraph(rng *rand.Rand) *glitchGraph {
	g := &glitchGraph{sources: 1 + rng.Intn(3)}
	n := g.sources + 3 + rng.Intn(6)
	for i := 0; i < n; i++ {
		var reads []int
		if i >= g.sources {
			reads = rng.Perm(i)[:1+rng.Intn(min(i, 3))]
		}
		g.reads = append(g.reads, reads)
		g.modulus = append(g.modulus, 2+rng.Intn(3))
	}
	return g
}

// glitchKernel is a glitchGraph on one kind of context.
type glitchKernel interface {
	set(source, value int)
	read(node int) int
	// watch starts an effect that reads nodes in order and passes on what it saw.
	watch(nodes []int, seen func([]int))
	// settle waits until done, and returns false if it gives up. What an effect
	// saw may be read only by done: an async effect can run again at any time.
	settle(done func() bool) bool
	close()
}

type glitchSync struct {
	ctx     *Context
	lock    func(func())
	sources []*Source[int]
	nodes   []Trackable[int]
}

func newGlitchSync(g *glitchGraph, ctx *Context, lock func(func())) *glitchSync {
	k := &glitchSync{ctx: ctx, lock: lock}
	lock(func() {
		for i := range g.reads {
			if i < g.sources {
				source := NewSource(ctx, 0)
				k.sources = append(k.sources, source)
				k.nodes = append(k.nodes, source)
				continue
			}
			reads, modulus := g.reads[i], g.modulus[i]
			k.nodes = append(k.nodes, NewComputed(ctx, func(c *Compute) int {
				sum := 0
				for _, r := range reads {
					value := Get(c, k.nodes[r])
					if g.observed != nil {
						g.observed(r, value)
					}
					sum += value
				}
				return sum % modulus
			}))
		}
	})
	return k
}

func (k *glitchSync) set(source, value int) { k.lock(func() { k.sources[source].Set(value) }) }
func (k *glitchSync) read(node int) (value int) {
	k.lock(func() {
		switch n := k.nodes[node].(type) {
		case *Source[int]:
			value = n.Get()
		case *Computed[int]:
			value = n.Get()
		}
	})
	return value
}
func (k *glitchSync) watch(nodes []int, seen func([]int)) {
	k.lock(func() {
		NewEffect(k.ctx, func(c *Compute) func() {
			var values []int
			for _, n := range nodes {
				values = append(values, Get(c, k.nodes[n]))
			}
			seen(values)
			return nil
		})
	})
}
func (k *glitchSync) settle(done func() bool) bool { return done() }
func (k *glitchSync) close()                       {}

type glitchAsync struct {
	ctx     *AsyncContext
	sources []*AsyncSource[int]
	nodes   []*AsyncComputed[int]
}

func newGlitchAsync(g *glitchGraph) *glitchAsync {
	k := &glitchAsync{ctx: NewAsyncContext()}
	for i := range g.reads {
		if i < g.sources {
			k.sources = append(k.sources, NewAsyncSource(k.ctx, 0))
			k.nodes = append(k.nodes, nil)
			continue
		}
		reads, modulus := g.reads[i], g.modulus[i]
		k.nodes = append(k.nodes, NewAsyncComputed(k.ctx, func(cc *AsyncComputeContext) (int, error) {
			sum := 0
			for _, r := range reads {
				value, err := k.track(cc, r)
				if err != nil {
					return 0, err
				}
				sum += value
			}
			return sum % modulus, nil
		}))
	}
	return k
}

func (k *glitchAsync) track(cc *AsyncComputeContext, node int) (int, error) {
	if node < len(k.sources) {
		return TrackSource(cc, k.sources[node]), nil
	}
	return TrackComputed(cc, k.nodes[node])
}
func (k *glitchAsync) set(source, value int) { k.sources[source].Set(value) }
func (k *glitchAsync) read(node int) int {
	if node < len(k.sources) {
		return k.sources[node].Get()
	}
	value, err := k.nodes[node].GetAsync(context.Background())
	if err != nil {
		panic(err)
	}
	return value
}
func (k *glitchAsync) watch(nodes []int, seen func([]int)) {
	k.ctx.EffectAsync(func(cc *AsyncComputeContext) func() {
		var values []int
		for _, n := range nodes {
			value, err := k.track(cc, n)
			if err != nil {
				return nil // superseded; the effect runs again
			}
			values = append(values, value)
		}
		k.ctx.do(func() { seen(values) })
		return nil
	})
}
func (k *glitchAsync) settle(done func() bool) bool {
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); {
		settled := false
		k.ctx.do(func() { settled = done() })
		if settled {
			return true
		}
	}
	return false
}
func (k *glitchAsync) close() { k.ctx.DisposeAsync() }

var glitchContexts = map[string]func(g *glitchGraph) glitchKernel{
	"Context": func(g *glitchGraph) glitchKernel {
		return newGlitchSync(g, NewContext(), func(fn func()) { fn() })
	},
	"ThreadSafeContext": func(g *glitchGraph) glitchKernel {
		ts := NewThreadSafeContext()
		return newGlitchSync(g, ts.Context(), func(fn func()) { ts.WithLock(func(*Context) { fn() }) })
	},
	"AsyncContext": func(g *glitchGraph) glitchKernel { return newGlitchAsync(g) },
}

// forEachGlitchContext runs body per context, by reads alone and with an effect.
func forEachGlitchContext(t *testing.T, body func(t *testing.T, build func(*glitchGraph) glitchKernel, effect bool)) {
	for name, build := range glitchContexts {
		t.Run(name+"/read", func(t *testing.T) { body(t, build, false) })
		t.Run(name+"/effect", func(t *testing.T) { body(t, build, true) })
	}
}

func TestComputedSeesADependencyThatAnotherOneRefreshed(t *testing.T) {
	// s; parity = s % 2; sum = (parity + s) % 2; both reads sum, then parity.
	graph := &glitchGraph{sources: 1, reads: [][]int{nil, {0}, {1, 0}, {2, 1}}, modulus: []int{0, 2, 2, 1000}}
	forEachGlitchContext(t, func(t *testing.T, build func(*glitchGraph) glitchKernel, effect bool) {
		// Dependencies are refreshed in the order of a Go map: try it often.
		for round := 0; round < 100; round++ {
			k := build(graph)
			// The effect reads both, or sum and parity themselves.
			var both, parts []int
			if effect {
				k.watch([]int{3}, func(values []int) { both = values })
				k.watch([]int{2, 1}, func(values []int) { parts = values })
			} else if got := k.read(3); got != 0 {
				t.Fatalf("both is %d at first", got)
			}
			k.settle(func() bool { return !effect || both != nil && parts != nil })
			k.set(0, 3)
			var got string
			if effect && !k.settle(func() bool { got = fmt.Sprint(both, parts); return got == "[1] [0 1]" }) {
				t.Fatalf("round %d: the effects saw %s, want [1] [0 1]", round, got)
			}
			if got := k.read(3); got != 1 {
				t.Fatalf("round %d: both is %d, want 1", round, got)
			}
			k.close()
		}
	})
}

func TestRandomGraphsMatchAPlainRecomputation(t *testing.T) {
	forEachGlitchContext(t, func(t *testing.T, build func(*glitchGraph) glitchKernel, effect bool) {
		for seed := int64(0); seed < 2000; seed++ {
			rng := rand.New(rand.NewSource(seed))
			graph := randomGlitchGraph(rng)
			n := len(graph.reads)
			k := build(graph)
			_, isSync := k.(*glitchSync)
			sources := make([]int, graph.sources)
			// A compute function never runs on a mix of old and new values.
			graph.observed = func(node, value int) {
				if want := graph.values(sources)[node]; value != want {
					t.Fatalf("seed %d: a computed ran with node %d = %d, want %d", seed, node, value, want)
				}
			}
			var watched, seen []int
			runs := 0
			var last []int
			matches := func() bool {
				last = seen
				values := graph.values(sources)
				for i, node := range watched {
					if len(seen) != len(watched) || seen[i] != values[node] {
						return false
					}
				}
				return true
			}
			if effect {
				watched = rng.Perm(n)[:1+rng.Intn(3)]
				k.watch(watched, func(values []int) { seen = values; runs++ })
				k.settle(matches)
			}
			for step := 0; step < 8; step++ {
				before, runsBefore := graph.values(sources), 0
				if isSync {
					runsBefore = runs
				}
				source := rng.Intn(graph.sources)
				sources[source] = rng.Intn(6)
				k.set(source, sources[source])
				values := graph.values(sources)
				if effect && !k.settle(matches) {
					t.Fatalf("seed %d step %d: the effect on %v saw %v, values %v, reads %v, moduli %v", seed, step, watched, last, values, graph.reads, graph.modulus)
				}
				if isSync && effect {
					want := runsBefore
					for _, node := range watched {
						if values[node] != before[node] {
							want = runsBefore + 1
						}
					}
					if runs != want {
						t.Fatalf("seed %d step %d: the effect ran %d times, want %d", seed, step, runs-runsBefore, want-runsBefore)
					}
				}
				for reads := rng.Intn(3); reads > 0; reads-- {
					node := rng.Intn(n)
					if got := k.read(node); got != values[node] {
						t.Fatalf("seed %d step %d: node %d is %d, want %d, reads %v, moduli %v", seed, step, node, got, values[node], graph.reads, graph.modulus)
					}
				}
			}
			k.close()
		}
	})
}

// Reading through the context registers no edge for the reader, but the node
// that is read must still depend on what it reads itself.
func TestUntrackedFirstReadKeepsTheDependenciesOfTheNode(t *testing.T) {
	// s; inner = s % 100; middle = inner % 100
	graph := &glitchGraph{sources: 1, reads: [][]int{nil, {0}, {1}}, modulus: []int{0, 100, 100}}
	forEachGlitchContext(t, func(t *testing.T, build func(*glitchGraph) glitchKernel, effect bool) {
		k := build(graph)
		defer k.close()
		if effect {
			// The first read happens inside the run of another node.
			var first []int
			k.watch([]int{0}, func([]int) {
				if s, isSync := k.(*glitchSync); isSync && first == nil {
					first = []int{s.nodes[2].(*Computed[int]).Get()}
				}
			})
		}
		if a, isAsync := k.(*glitchAsync); isAsync && effect {
			outer := NewAsyncComputed(a.ctx, func(cc *AsyncComputeContext) (int, error) {
				return a.nodes[2].GetAsync(cc.Context())
			})
			if value, err := outer.GetAsync(context.Background()); value != 0 || err != nil {
				t.Fatalf("outer is %d, %v", value, err)
			}
		}
		for want := 0; want < 4; want++ {
			k.set(0, want)
			if got := k.read(2); got != want {
				t.Fatalf("read %d, want %d", got, want)
			}
		}
	})
}
