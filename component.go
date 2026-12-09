package lifecycle

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

type (
	// Component describes a runtime component of an application.
	//
	// A component can be a REST/go-swagger server, gRPC server, consumer,
	// scheduler, background worker, ops HTTP server, or any other process that
	// must start and stop with the application.
	//
	// Run must start the component's work loop and block while the component is
	// running. Stop must initiate the component's graceful shutdown. Run must
	// return after Stop.
	Component interface {
		Name() string
		Run(ctx context.Context) error
		Stop(ctx context.Context) error
	}

	// ComponentFunc adapts run and stop functions to the Component interface.
	ComponentFunc struct {
		name string
		run  func(ctx context.Context) error
		stop func(ctx context.Context) error
	}

	// Group manages the startup and graceful shutdown of an application's runtime components.
	Group struct {
		components      []Component
		stopping        atomic.Bool
		shutdownTimeout time.Duration
	}
)

// NewComponent creates a runtime component from run and stop functions.
func NewComponent(
	name string,
	run func(ctx context.Context) error,
	stop func(ctx context.Context) error,
) ComponentFunc {
	return ComponentFunc{
		name: name,
		run:  run,
		stop: stop,
	}
}

// Name returns the runtime component's human-readable name.
func (c ComponentFunc) Name() string {
	if c.name == "" {
		return "unnamed_component"
	}

	return c.name
}

// Run starts the runtime component.
func (c ComponentFunc) Run(ctx context.Context) error {
	if c.run == nil {
		return nil
	}

	return c.run(ctx)
}

// Stop stops the runtime component.
func (c ComponentFunc) Stop(ctx context.Context) error {
	if c.stop == nil {
		return nil
	}

	return c.stop(ctx)
}

// NewGroup creates a group of runtime components with a shared graceful shutdown timeout.
func NewGroup(shutdownTimeout time.Duration) *Group {
	return &Group{shutdownTimeout: shutdownTimeout}
}

// IsStopping reports whether the runtime components are stopping.
func (g *Group) IsStopping() bool {
	return g.stopping.Load()
}

// RegisterComponent adds a runtime component to the group.
func (g *Group) RegisterComponent(component Component) {
	g.components = append(g.components, component)
}

// Run starts the runtime components and blocks until the lifecycle ends.
//
// The lifecycle is intentionally simple:
//  1. Each component's Run method starts in its own goroutine.
//  2. The group waits for the main context to be canceled or for a component to fail.
//  3. Once shutdown starts, Stop is called for all components in parallel.
//  4. The group waits for all Run and Stop methods, up to shutdownTimeout.
//  5. Run, Stop, and timeout errors are joined with errors.Join.
func (g *Group) Run(ctx context.Context) error {
	runErrCh := make(chan error, len(g.components))
	runDoneCh := make(chan struct{})
	var runWG sync.WaitGroup

	for _, component := range g.components {
		runWG.Add(1)
		go func(component Component) {
			defer runWG.Done()

			if err := component.Run(ctx); err != nil {
				runErrCh <- fmt.Errorf("run component %q: %w", component.Name(), err)
			}
		}(component)
	}

	go func() {
		runWG.Wait()
		close(runDoneCh)
	}()

	var firstRunErr error

	select {
	case <-ctx.Done():
	case firstRunErr = <-runErrCh:
	case <-runDoneCh:
	}

	g.stopping.Store(true)

	shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), g.shutdownTimeout)
	defer cancel()

	stopErrCh := make(chan error, len(g.components))
	var stopWG sync.WaitGroup

	for _, component := range g.components {
		stopWG.Add(1)
		go func(component Component) {
			defer stopWG.Done()

			if err := component.Stop(shutdownCtx); err != nil {
				stopErrCh <- fmt.Errorf("stop component %q: %w", component.Name(), err)
			}
		}(component)
	}

	shutdownDoneCh := make(chan struct{})
	go func() {
		stopWG.Wait()
		runWG.Wait()
		close(shutdownDoneCh)
	}()

	var shutdownErr error
	select {
	case <-shutdownDoneCh:
	case <-shutdownCtx.Done():
		shutdownErr = fmt.Errorf("%w after %s", ErrShutdownTimeout, g.shutdownTimeout)
	}

	return joinLifecycleErrors(firstRunErr, runErrCh, stopErrCh, shutdownErr)
}
