// Package lifecycle provides a shared mechanism for starting and gracefully
// shutting down an application's runtime components.
//
// The package does not depend on HTTP, gRPC, queues, Prometheus, or other
// specific technologies. It manages only the Component contract: it starts
// components, waits for the main context to be canceled or a runtime component
// to exit early, calls Stop in parallel, limits shutdown to the configured
// timeout, and returns joined errors through errors.Join.
package lifecycle
