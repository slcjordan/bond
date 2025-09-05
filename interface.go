package bond

import (
	"context"
)

type Handler[Input, Output any] interface {
	Handle(context.Context, Input) (Output, error)
}
