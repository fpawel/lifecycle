package lifecycle

import "errors"

var (
	// ErrInterrupted означает штатное завершение приложения по отмене контекста.
	ErrInterrupted = errors.New("interrupted")

	// ErrShutdownTimeout означает, что компоненты не успели завершить Run и Stop
	// за отведённое время graceful shutdown.
	ErrShutdownTimeout = errors.New("shutdown timeout")
)

// joinLifecycleErrors объединяет ошибки запуска и остановки компонентов.
func joinLifecycleErrors(firstRunErr error, runErrCh, stopErrCh <-chan error, additionalErrs ...error) error {
	var errs []error

	if firstRunErr != nil {
		errs = append(errs, firstRunErr)
	}

	errs = append(errs, drainErrors(runErrCh)...)
	errs = append(errs, drainErrors(stopErrCh)...)

	for _, err := range additionalErrs {
		if err != nil {
			errs = append(errs, err)
		}
	}

	if len(errs) == 0 {
		return ErrInterrupted
	}

	return errors.Join(errs...)
}

func drainErrors(errCh <-chan error) []error {
	var errs []error

	for {
		select {
		case err, ok := <-errCh:
			if !ok {
				return errs
			}
			errs = append(errs, err)
		default:
			return errs
		}
	}
}
