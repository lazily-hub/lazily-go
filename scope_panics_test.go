package lazily

import (
	"runtime"
	"slices"
	"testing"
)

// A scope that closes disposes every member, also when a cleanup panics. The
// caller gets the first panic.

// panicOf runs fn and returns what it panics with, or nil.
func panicOf(fn func()) (r any) {
	defer func() { r = recover() }()
	fn()
	return nil
}

type scopeMembers struct {
	ctx     *Context
	src     *Source[int]
	nodes   []GraphNode
	runs    []int
	cleaned []int
}

// fillScope adds a source, a computed and one effect for each entry of panics.
// The cleanup of an effect panics with its entry, unless the entry is nil.
func fillScope(ctx *Context, scope *TeardownScope, panics []any) *scopeMembers {
	m := &scopeMembers{ctx: ctx, src: NewSource(ctx, 0), runs: make([]int, len(panics))}
	m.nodes = append(m.nodes, Own(scope, NewSource(ctx, 0)))
	computed := Own(scope, NewComputed(ctx, func(c *Compute) int { return Get(c, m.src) }))
	computed.Get()
	m.nodes = append(m.nodes, computed)
	for i, p := range panics {
		m.nodes = append(m.nodes, Own(scope, NewEffect(ctx, func(c *Compute) func() {
			Get(c, m.src)
			m.runs[i]++
			return func() {
				m.cleaned = append(m.cleaned, i)
				if p != nil {
					panic(p)
				}
			}
		})))
	}
	return m
}

func (m *scopeMembers) assertGone(t *testing.T) {
	t.Helper()
	want := make([]int, len(m.runs))
	for i := range want {
		want[i] = len(want) - 1 - i
	}
	if !slices.Equal(m.cleaned, want) {
		t.Errorf("cleanups ran as %v, want %v: each once, the last effect first", m.cleaned, want)
	}
	for i, n := range m.nodes {
		if !m.ctx.IsDisposed(n) {
			t.Errorf("member %d is still active", i)
		}
	}
	if got := m.ctx.DependentCount(m.src); got != 0 {
		t.Errorf("the source still has %d dependents", got)
	}
	m.src.Set(1)
	for i, runs := range m.runs {
		if runs != 1 {
			t.Errorf("effect %d ran %d times, want 1", i, runs)
		}
	}
}

func TestScopeCloseDisposesEveryMemberWhenACleanupPanics(t *testing.T) {
	ctx := NewContext()
	scope := ctx.Scope()
	m := fillScope(ctx, scope, []any{nil, "cleanup", nil})
	if got := panicOf(scope.Close); got != "cleanup" {
		t.Errorf("Close panicked with %v, want cleanup", got)
	}
	if scope.Len() != 0 {
		t.Errorf("the scope still owns %d nodes", scope.Len())
	}
	if got := panicOf(scope.Close); got != nil {
		t.Errorf("a second Close panicked with %v", got)
	}
	m.assertGone(t)
}

func TestScopeCloseReportsTheFirstOfSeveralPanics(t *testing.T) {
	ctx := NewContext()
	scope := ctx.Scope()
	// The last effect is disposed first.
	m := fillScope(ctx, scope, []any{"third", "second", "first"})
	if got := panicOf(scope.Close); got != "first" {
		t.Errorf("Close panicked with %v, want first", got)
	}
	m.assertGone(t)
}

func TestWithScopeDisposesEveryMemberWhenACleanupPanics(t *testing.T) {
	ctx := NewContext()
	var m *scopeMembers
	got := panicOf(func() {
		ctx.WithScope(func(s *TeardownScope) { m = fillScope(ctx, s, []any{nil, "cleanup", nil}) })
	})
	if got != "cleanup" {
		t.Errorf("WithScope panicked with %v, want cleanup", got)
	}
	m.assertGone(t)
}

func TestThreadSafeScopeDisposesEveryMemberAndReleasesTheLock(t *testing.T) {
	ts := NewThreadSafeContext()
	var m *scopeMembers
	got := panicOf(func() {
		ts.WithLock(func(ctx *Context) {
			ctx.WithScope(func(s *TeardownScope) { m = fillScope(ctx, s, []any{nil, "cleanup", nil}) })
		})
	})
	if got != "cleanup" {
		t.Errorf("WithScope panicked with %v, want cleanup", got)
	}
	done := make(chan struct{})
	go func() { defer close(done); ts.WithLock(func(*Context) {}) }()
	<-done
	m.assertGone(t)
}

// t.FailNow in a cleanup ends the goroutine without a panic value.
func TestScopeCloseDisposesEveryMemberWhenACleanupEndsTheGoroutine(t *testing.T) {
	ctx := NewContext()
	src := NewSource(ctx, 0)
	scope := ctx.Scope()
	first := Own(scope, NewEffect(ctx, func(c *Compute) func() { Get(c, src); return nil }))
	Own(scope, NewEffect(ctx, func(c *Compute) func() { Get(c, src); return runtime.Goexit }))
	done := make(chan struct{})
	go func() { defer close(done); scope.Close() }()
	<-done
	if first.IsActive() || ctx.DependentCount(src) != 0 {
		t.Error("a member is still active")
	}
}

// The async plane ignores the panic of a cleanup, so nothing reaches the caller.
func TestAsyncTeardownFinishesWhenCleanupsPanic(t *testing.T) {
	for name, teardown := range map[string]func(c *AsyncContext, s *AsyncTeardownScope){
		"scope":   func(_ *AsyncContext, s *AsyncTeardownScope) { s.Close() },
		"context": func(c *AsyncContext, _ *AsyncTeardownScope) { c.DisposeAsync() },
	} {
		t.Run(name, func(t *testing.T) {
			ctx := NewAsyncContext()
			defer ctx.DisposeAsync()
			src := NewAsyncSource(ctx, 0)
			scope := ctx.Scope()
			cleaned := 0
			var effects []*AsyncEffectHandle
			for range 3 {
				effects = append(effects, OwnAsync(scope, ctx.EffectAsync(func(cc *AsyncComputeContext) func() {
					TrackSource(cc, src)
					return func() { cleaned++; panic("cleanup") }
				})))
			}
			for _, e := range effects {
				waitFor(t, func() (ran bool) {
					ctx.do(func() { ran = e.cleanup != nil })
					return ran
				})
			}
			if got := panicOf(func() { teardown(ctx, scope) }); got != nil {
				t.Errorf("teardown panicked with %v", got)
			}
			if cleaned != 3 {
				t.Errorf("%d cleanups ran, want 3", cleaned)
			}
			for i, e := range effects {
				if e.IsActive() {
					t.Errorf("effect %d is still active", i)
				}
			}
		})
	}
}
