package replication

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/artanebibi/agentvisor/operator/internal/state"
)

const requestTimeout = 15 * time.Second

type Client struct {
	Endpoint string
	HTTP     *http.Client
}

func (c *Client) Ping(ctx context.Context) error {
	_, err := c.call(ctx, http.MethodGet, "/v1/ping", nil, nil)
	return err
}

func (c *Client) Applied(ctx context.Context, task string) (*int64, error) {
	var found progress
	_, err := c.call(ctx, http.MethodGet, path(task, ""), nil, &found)
	return found.Applied, err
}

func (c *Client) Summary(ctx context.Context, task string) (*state.Summary, error) {
	found := &state.Summary{}
	_, err := c.call(ctx, http.MethodGet, path(task, "/summary"), nil, found)
	return found, err
}

func (c *Client) Check(ctx context.Context, task string, definition Definition) (string, error) {
	body, err := json.Marshal(definition)
	if err != nil {
		return "", err
	}
	var found verdict
	_, err = c.call(ctx, http.MethodPost, path(task, "/check"), bytes.NewReader(body), &found)
	return found.Problem, err
}

func (c *Client) Start(ctx context.Context, task string) (started, error) {
	var found started
	_, err := c.call(ctx, http.MethodPost, path(task, "/start"), nil, &found)
	return found, err
}

func (c *Client) Apply(ctx context.Context, task string, epoch int64, changes []state.Change) (int64, int64, error) {
	body, err := json.Marshal(batch{Epoch: epoch, Changes: changes})
	if err != nil {
		return 0, 0, err
	}
	var reached progress
	sent, err := c.call(ctx, http.MethodPost, path(task, "/changes"), bytes.NewReader(body), &reached)
	if err == nil && reached.Applied == nil {
		err = fmt.Errorf("the peer did not say how far it got")
	}
	if err != nil {
		return 0, sent, err
	}
	return *reached.Applied, sent, nil
}

func (c *Client) Copy(ctx context.Context, store *state.Store, task string) (int64, int64, error) {
	reader, writer := io.Pipe()
	defer func() { _ = reader.Close() }()
	go func() {
		buffer := bufio.NewWriterSize(writer, 1<<16)
		lines := json.NewEncoder(buffer)
		err := store.Snapshot(ctx, task,
			func(epoch, seq int64) error { return lines.Encode(copyLine{Epoch: epoch, Seq: seq}) },
			func(change state.Change) error { return lines.Encode(copyLine{Change: &change}) },
		)
		if err == nil {
			err = lines.Encode(copyLine{End: true})
		}
		if err == nil {
			err = buffer.Flush()
		}
		_ = writer.CloseWithError(err)
	}()
	var reached progress
	sent, err := c.call(ctx, http.MethodPost, path(task, "/copy"), reader, &reached)
	if err == nil && reached.Applied == nil {
		err = fmt.Errorf("the peer did not say how far it got")
	}
	if err != nil {
		return 0, sent, err
	}
	return *reached.Applied, sent, nil
}

func path(task, suffix string) string { return "/v1/tasks/" + url.PathEscape(task) + suffix }

type counter struct {
	io.Reader
	read int64
}

func (c *counter) Read(p []byte) (int, error) {
	n, err := c.Reader.Read(p)
	c.read += int64(n)
	return n, err
}

func (c *Client) call(ctx context.Context, method, path string, body io.Reader, answer any) (int64, error) {
	if c == nil {
		return 0, errors.New("there is no connection to the peer yet")
	}
	if !strings.HasSuffix(path, "/copy") {
		limited, cancel := context.WithTimeout(ctx, requestTimeout)
		defer cancel()
		ctx = limited
	}
	sent := &counter{Reader: body}
	if body != nil {
		body = sent
	}
	request, err := http.NewRequestWithContext(ctx, method, strings.TrimSuffix(c.Endpoint, "/")+path, body)
	if err != nil {
		return 0, err
	}
	response, err := c.HTTP.Do(request)
	if err != nil {
		return 0, err
	}
	defer func() { _ = response.Body.Close() }()
	switch response.StatusCode {
	case http.StatusOK:
		if answer == nil {
			return sent.read, nil
		}
		return sent.read, json.NewDecoder(response.Body).Decode(answer)
	case http.StatusConflict:
		var refused refusal
		if err := json.NewDecoder(response.Body).Decode(&refused); err != nil {
			return 0, err
		}
		if refused.Reason == "gap" {
			return 0, &state.GapError{Applied: refused.Applied}
		}
		return 0, state.ErrNotSource
	default:
		text, _ := io.ReadAll(io.LimitReader(response.Body, 500))
		return 0, fmt.Errorf("the peer answered %s: %s", response.Status, strings.TrimSpace(string(text)))
	}
}
