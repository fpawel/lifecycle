# lifecycle

Go-пакет для запуска runtime-компонентов приложения и координации graceful shutdown.

```text
github.com/fpawel/lifecycle
```

## Подключение

```bash
go get github.com/fpawel/lifecycle@latest
```

## Использование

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

`Run` каждого зарегистрированного компонента запускается параллельно. Остановка начинается при отмене основного контекста, ошибке одного из компонентов либо завершении всех компонентов. Затем `Stop` вызывается параллельно для всех компонентов. Lifecycle ожидает завершения всех `Run` и `Stop` не дольше заданного `shutdownTimeout`. Если хотя бы один метод не завершился вовремя, `Run` возвращает ошибку `ErrShutdownTimeout`.

## Проверка

```bash
make tidy
make lint
make test
```

## Лицензия

MIT. Подробности в файле [LICENSE](LICENSE).
