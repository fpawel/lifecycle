package lifecycle

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

var (
	errRunFailed  = errors.New("run failed")
	errStopFailed = errors.New("stop failed")
)

func TestRunComponentsStopsAllComponentsAfterContextCancel(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())

	g := NewGroup(time.Second)
	component1 := newTestComponent("component_1")
	component2 := newTestComponent("component_2")
	g.RegisterComponent(component1)
	g.RegisterComponent(component2)

	errCh := make(chan error, 1)
	go func() {
		errCh <- g.Run(ctx)
	}()

	component1.waitStarted(t)
	component2.waitStarted(t)

	cancel()

	err := <-errCh
	if !errors.Is(err, ErrInterrupted) {
		t.Fatalf("Run() error = %v, want ErrInterrupted", err)
	}
	if !component1.stopped.Load() {
		t.Fatal("component_1 was not stopped")
	}
	if !component2.stopped.Load() {
		t.Fatal("component_2 was not stopped")
	}
}

func TestRunComponentsStopsAllComponentsAfterRunError(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	g := NewGroup(time.Second)

	component1 := newTestComponent("component_1")
	component1.failOnStart = true
	component1.runErr = errRunFailed

	component2 := newTestComponent("component_2")

	g.RegisterComponent(component1)
	g.RegisterComponent(component2)

	errCh := make(chan error, 1)
	go func() {
		errCh <- g.Run(ctx)
	}()

	component1.waitStarted(t)
	component2.waitStarted(t)

	err := <-errCh
	if !errors.Is(err, errRunFailed) {
		t.Fatalf("Run() error = %v, want run failure", err)
	}
	if !component2.stopped.Load() {
		t.Fatal("component_2 was not stopped")
	}
}

func TestRunComponentsJoinsRunAndStopErrors(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())

	g := NewGroup(time.Second)

	component1 := newTestComponent("component_1")
	component1.runErr = errRunFailed

	component2 := newTestComponent("component_2")
	component2.stopErr = errStopFailed

	g.RegisterComponent(component1)
	g.RegisterComponent(component2)

	errCh := make(chan error, 1)
	go func() {
		errCh <- g.Run(ctx)
	}()

	component1.waitStarted(t)
	component2.waitStarted(t)
	cancel()

	err := <-errCh
	if errors.Is(err, ErrInterrupted) {
		t.Fatalf("Run() error = %v, must not be ErrInterrupted", err)
	}
	if !errors.Is(err, errRunFailed) {
		t.Fatalf("Run() error = %v, want run failure", err)
	}
	if !errors.Is(err, errStopFailed) {
		t.Fatalf("Run() error = %v, want stop failure", err)
	}
}

type testComponent struct {
	name        string
	runErr      error
	stopErr     error
	started     chan struct{}
	failOnStart bool
	stopped     atomic.Bool
}

func newTestComponent(name string) *testComponent {
	return &testComponent{
		name:    name,
		started: make(chan struct{}),
	}
}

func (c *testComponent) Name() string {
	return c.name
}

func (c *testComponent) Run(_ context.Context) error {
	close(c.started)
	if c.failOnStart {
		return c.runErr
	}

	for !c.stopped.Load() {
		time.Sleep(time.Millisecond)
	}

	return c.runErr
}

func (c *testComponent) Stop(_ context.Context) error {
	c.stopped.Store(true)

	return c.stopErr
}

func (c *testComponent) waitStarted(t *testing.T) {
	t.Helper()

	select {
	case <-c.started:
	case <-time.After(time.Second):
		t.Fatal("component was not started")
	}
}

func TestRunReturnsOnShutdownTimeoutWhenStopDoesNotFinish(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())
	component := newBlockingComponent()
	defer close(component.stopRelease)
	defer close(component.runRelease)

	g := NewGroup(50 * time.Millisecond)
	g.RegisterComponent(component)

	errCh := make(chan error, 1)
	go func() {
		errCh <- g.Run(ctx)
	}()

	component.waitStarted(t)
	cancel()
	component.waitStopStarted(t)

	select {
	case err := <-errCh:
		if !errors.Is(err, ErrShutdownTimeout) {
			t.Fatalf("Run() error = %v, want ErrShutdownTimeout", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Run() did not return after shutdown timeout")
	}
}

func TestRunReturnsOnShutdownTimeoutWhenRunDoesNotFinishAfterStop(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())
	component := newBlockingComponent()
	defer close(component.runRelease)
	close(component.stopRelease)

	g := NewGroup(50 * time.Millisecond)
	g.RegisterComponent(component)

	errCh := make(chan error, 1)
	go func() {
		errCh <- g.Run(ctx)
	}()

	component.waitStarted(t)
	cancel()
	component.waitStopStarted(t)

	select {
	case err := <-errCh:
		if !errors.Is(err, ErrShutdownTimeout) {
			t.Fatalf("Run() error = %v, want ErrShutdownTimeout", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Run() did not return after shutdown timeout")
	}
}

type blockingComponent struct {
	started     chan struct{}
	stopStarted chan struct{}
	runRelease  chan struct{}
	stopRelease chan struct{}
}

func newBlockingComponent() *blockingComponent {
	return &blockingComponent{
		started:     make(chan struct{}),
		stopStarted: make(chan struct{}),
		runRelease:  make(chan struct{}),
		stopRelease: make(chan struct{}),
	}
}

func (c *blockingComponent) Name() string {
	return "blocking_component"
}

func (c *blockingComponent) Run(_ context.Context) error {
	close(c.started)
	<-c.runRelease

	return nil
}

func (c *blockingComponent) Stop(_ context.Context) error {
	close(c.stopStarted)
	<-c.stopRelease

	return nil
}

func (c *blockingComponent) waitStarted(t *testing.T) {
	t.Helper()

	select {
	case <-c.started:
	case <-time.After(time.Second):
		t.Fatal("component was not started")
	}
}

func (c *blockingComponent) waitStopStarted(t *testing.T) {
	t.Helper()

	select {
	case <-c.stopStarted:
	case <-time.After(time.Second):
		t.Fatal("component stop was not started")
	}
}
