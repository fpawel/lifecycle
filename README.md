# lifecycle

A Go package for starting application runtime components and coordinating graceful shutdown.

```text
github.com/fpawel/lifecycle
```

## Installation

```bash
go get github.com/fpawel/lifecycle@latest
```

## Usage

```go
group := lifecycle.NewGroup(10 * time.Second)
group.RegisterComponent(lifecycle.NewComponent(
    "http_server",
    server.Run,
    server.Stop,
))

if err := group.Run(ctx); err != nil && !errors.Is(err, lifecycle.ErrInterrupted) {
    return err
}
```

Each registered component's `Run` method starts in parallel. Shutdown begins when the main context is canceled, a component returns an error, or all components finish. The group then calls `Stop` for every component in parallel. It waits for all `Run` and `Stop` methods for at most the configured `shutdownTimeout`. If any method does not finish in time, `Run` returns `ErrShutdownTimeout`.

## Checks

```bash
make tidy
make lint
make test
```

## License

MIT. See [LICENSE](LICENSE) for details.
