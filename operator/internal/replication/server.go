package replication

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"

	"github.com/artanebibi/agentvisor/operator/internal/state"
)

const maxBatchBytes = 64 << 20

type batch struct {
	Epoch   int64          `json:"epoch"`
	Changes []state.Change `json:"changes"`
}

type progress struct {
	Applied *int64 `json:"applied_seq"`
}

type refusal struct {
	Reason  string `json:"reason"`
	Applied *int64 `json:"applied_seq,omitempty"`
}

type verdict struct {
	Problem string `json:"problem"`
}

type started struct {
	Working bool   `json:"working"`
	Message string `json:"message"`
}

type Host interface {
	Check(ctx context.Context, source, task string, definition Definition) (string, error)
	Start(ctx context.Context, task string) (started, error)
}

type copyLine struct {
	Epoch  int64         `json:"epoch,omitempty"`
	Seq    int64         `json:"seq,omitempty"`
	Change *state.Change `json:"change,omitempty"`
	End    bool          `json:"end,omitempty"`
}

func Handler(store *state.Store, host Host, caller func(*http.Request) (string, error)) http.Handler {
	mux := http.NewServeMux()
	handle := func(pattern string, serve func(r *http.Request, source, task string) (any, error)) {
		mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
			source, err := caller(r)
			if err != nil {
				http.Error(w, err.Error(), http.StatusForbidden)
				return
			}
			answer, err := serve(r, source, r.PathValue("task"))
			code := http.StatusOK
			var gap *state.GapError
			switch {
			case errors.As(err, &gap):
				code, answer = http.StatusConflict, refusal{Reason: "gap", Applied: gap.Applied}
			case errors.Is(err, state.ErrNotSource):
				code, answer = http.StatusConflict, refusal{Reason: "not_source"}
			case err != nil:
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(code)
			_ = json.NewEncoder(w).Encode(answer)
		})
	}
	handle("GET /v1/ping", func(*http.Request, string, string) (any, error) { return struct{}{}, nil })
	handle("GET /v1/tasks/{task}", func(r *http.Request, _, task string) (any, error) {
		applied, err := store.Applied(r.Context(), task)
		return progress{applied}, err
	})
	handle("GET /v1/tasks/{task}/summary", func(r *http.Request, _, task string) (any, error) {
		return store.Summary(r.Context(), task)
	})
	handle("POST /v1/tasks/{task}/check", func(r *http.Request, source, task string) (any, error) {
		var definition Definition
		if err := json.NewDecoder(io.LimitReader(r.Body, maxBatchBytes)).Decode(&definition); err != nil {
			return nil, err
		}
		problem, err := host.Check(r.Context(), source, task, definition)
		return verdict{problem}, err
	})
	handle("POST /v1/tasks/{task}/start", func(r *http.Request, _, task string) (any, error) {
		return host.Start(r.Context(), task)
	})
	handle("POST /v1/tasks/{task}/changes", func(r *http.Request, source, task string) (any, error) {
		var sent batch
		if err := json.NewDecoder(io.LimitReader(r.Body, maxBatchBytes)).Decode(&sent); err != nil {
			return nil, err
		}
		applied, err := store.Apply(r.Context(), source, task, sent.Epoch, sent.Changes)
		return progress{&applied}, err
	})
	handle("POST /v1/tasks/{task}/copy", func(r *http.Request, source, task string) (any, error) {
		lines := json.NewDecoder(r.Body)
		var first copyLine
		if err := lines.Decode(&first); err != nil {
			return nil, err
		}
		err := store.Replace(r.Context(), source, task, first.Epoch, first.Seq, func() (*state.Change, error) {
			var line copyLine
			if err := lines.Decode(&line); err != nil {
				return nil, fmt.Errorf("the copy was cut off: %w", err)
			}
			if !line.End && line.Change == nil {
				return nil, errors.New("empty line in the copy")
			}
			return line.Change, nil
		})
		return progress{&first.Seq}, err
	})
	return mux
}
