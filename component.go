package lifecycle

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

type (
	// Component описывает runtime-компонент приложения.
	//
	// Компонентом может быть REST/go-swagger server, gRPC server, consumer,
	// scheduler, background worker, ops HTTP server или любой другой процесс,
	// который должен запускаться и останавливаться вместе с приложением.
	//
	// Run должен запускать рабочий цикл компонента и блокироваться, пока компонент
	// работает. Stop должен инициировать graceful shutdown компонента. После Stop
	// метод Run должен завершиться.
	Component interface {
		Name() string
		Run(ctx context.Context) error
		Stop(ctx context.Context) error
	}

	// ComponentFunc адаптирует функции запуска и остановки под интерфейс Component.
	ComponentFunc struct {
		name string
		run  func(ctx context.Context) error
		stop func(ctx context.Context) error
	}

	// Group управляет запуском и graceful shutdown runtime-компонентов приложения.
	Group struct {
		components      []Component
		stopping        atomic.Bool
		shutdownTimeout time.Duration
	}
)

// NewComponent создаёт runtime-компонент из функций запуска и остановки.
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

// Name возвращает человекочитаемое имя runtime-компонента.
func (c ComponentFunc) Name() string {
	if c.name == "" {
		return "unnamed_component"
	}

	return c.name
}

// Run запускает runtime-компонент.
func (c ComponentFunc) Run(ctx context.Context) error {
	if c.run == nil {
		return nil
	}

	return c.run(ctx)
}

// Stop останавливает runtime-компонент.
func (c ComponentFunc) Stop(ctx context.Context) error {
	if c.stop == nil {
		return nil
	}

	return c.stop(ctx)
}

// NewGroup создаёт группу runtime-компонентов с общим timeout graceful shutdown.
func NewGroup(shutdownTimeout time.Duration) *Group {
	return &Group{shutdownTimeout: shutdownTimeout}
}

// IsStopping сообщает, началась ли остановка runtime-компонентов.
func (g *Group) IsStopping() bool {
	return g.stopping.Load()
}

// RegisterComponent добавляет runtime-компонент в группу.
func (g *Group) RegisterComponent(component Component) {
	g.components = append(g.components, component)
}

// Run запускает runtime-компоненты и блокируется до завершения lifecycle.
//
// Lifecycle intentionally simple:
//  1. Run каждого компонента запускается в отдельной goroutine.
//  2. Приложение ждёт отмену основного контекста или раннее падение компонента.
//  3. После начала остановки Stop всех компонентов вызывается параллельно.
//  4. Приложение ждёт завершения всех Run и Stop не дольше shutdownTimeout.
//  5. Ошибки Run/Stop и timeout объединяются через errors.Join.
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
