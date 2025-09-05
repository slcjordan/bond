package http

import (
	"encoding"
	"encoding/json"
	"io"
	"log"
	"net/http"

	"github.com/slcjordan/bond"
	"go.temporal.io/sdk/client"
)

func TextHandler[I encoding.TextUnmarshaler, O encoding.TextMarshaler](c bond.Contract[I, O], wClient client.Client) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		var input I
		body, err := io.ReadAll(r.Body)
		if err != nil {
			log.Printf("could not read %T request body for %q workflow: %s", input, c.Name, err)
			http.Error(w, err.Error(), 500)
			return
		}
		err = input.UnmarshalText(body)
		if err != nil {
			log.Printf("could not decode %T from request body for %q workflow: %s", input, c.Name, err)
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		exe, err := wClient.ExecuteWorkflow(
			ctx, client.StartWorkflowOptions{
				TaskQueue: c.Queue(),
			}, c.Workflow(), input,
		)
		if err != nil {
			log.Printf("could not execute workflow %q: %s", c.Name, err)
			http.Error(w, err.Error(), 500)
			return
		}
		var result O
		err = exe.Get(ctx, &result)
		if err != nil {
			log.Printf("could not get workflow %q results: %s", c.Name, err)
			http.Error(w, err.Error(), 500)
			return
		}
		enc := json.NewEncoder(w)
		enc.SetIndent("", "  ")
		err = enc.Encode(result)
		if err != nil {
			log.Printf("could not encode workflow %q results: %s", c.Name, err)
			http.Error(w, err.Error(), 500)
			return
		}
	}
}

func BinaryHandler[I encoding.BinaryUnmarshaler, O encoding.BinaryMarshaler](c bond.Contract[I, O], wClient client.Client) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		var input I
		body, err := io.ReadAll(r.Body)
		if err != nil {
			log.Printf("could not read %T request body for %q workflow: %s", input, c.Name, err)
			http.Error(w, err.Error(), 500)
			return
		}
		err = input.UnmarshalBinary(body)
		if err != nil {
			log.Printf("could not decode %T from request body for %q workflow: %s", input, c.Name, err)
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		exe, err := wClient.ExecuteWorkflow(
			ctx, client.StartWorkflowOptions{
				TaskQueue: c.Queue(),
			}, c.Workflow(), input,
		)
		if err != nil {
			log.Printf("could not execute workflow %q: %s", c.Name, err)
			http.Error(w, err.Error(), 500)
			return
		}
		var result O
		err = exe.Get(ctx, &result)
		if err != nil {
			log.Printf("could not get workflow %q results: %s", c.Name, err)
			http.Error(w, err.Error(), 500)
			return
		}
		enc := json.NewEncoder(w)
		enc.SetIndent("", "  ")
		err = enc.Encode(result)
		if err != nil {
			log.Printf("could not encode workflow %q results: %s", c.Name, err)
			http.Error(w, err.Error(), 500)
			return
		}
	}
}
