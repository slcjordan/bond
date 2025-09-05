package bond

import (
	"context"
)

type Strategy string
type Priority string

const (
	Async Strategy = "async"
	Sync  Strategy = "sync"

	High Priority = "high"
	Low  Priority = "low"
)

type Contract[I, O any] struct {
	Version  string   // example: "v1", "v2"
	Priority Priority // example: "high", "low"
	Strategy Strategy
	Domain   string
	Name     string
}

func (c Contract[I, O]) Queue() string {
	return "/" + c.Version +
		"/" + string(c.Priority) +
		"/" + string(c.Strategy) +
		"/" + c.Domain
}

func (c Contract[I, O]) Workflow() string {
	return "/" + c.Version +
		"/workflow" +
		"/" + c.Domain +
		"/" + string(c.Name)
}

func (c Contract[I, O]) Activity() string {
	return "/" + c.Version +
		"/activity" +
		"/" + c.Domain +
		"/" + string(c.Name)
}

type HandlerFunc[I, O any] func(context.Context, I) (O, error)

func (h HandlerFunc[I, O]) Handle(parent context.Context, input I) (O, error) {
	return h(parent, input)
}
