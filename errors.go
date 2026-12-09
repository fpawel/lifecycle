package lifecycle

import "errors"

var (
	// ErrInterrupted indicates that the application stopped normally after its context was canceled.
	ErrInterrupted = errors.New("interrupted")

	// ErrShutdownTimeout indicates that the components did not finish Run and Stop
	// within the graceful shutdown timeout.
	ErrShutdownTimeout = errors.New("shutdown timeout")
)

// joinLifecycleErrors joins component startup and shutdown errors.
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
