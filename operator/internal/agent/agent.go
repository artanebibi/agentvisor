package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"time"
)

const (
	ExitFinished       = 0
	ExitPaused         = 10
	ExitStale          = 11
	ExitNeedsAttention = 12
)

const (
	StateStarting = "starting"
	StatePaused   = "paused"
)

type Counts struct {
	Steps               int64 `json:"steps"`
	ToolsReplayed       int64 `json:"tools_replayed"`
	StaleWritesRejected int64 `json:"stale_writes_rejected"`
}

type Status struct {
	TaskID        string `json:"task_id"`
	Epoch         int64  `json:"epoch"`
	State         string `json:"state"`
	Step          *int64 `json:"step"`
	Detail        string `json:"detail"`
	StepAbandoned bool   `json:"step_abandoned"`
	Counts        Counts `json:"counts"`
}

var client = &http.Client{Timeout: 2 * time.Second}

func GetStatus(ctx context.Context, ip string, port int32) (*Status, error) {
	return call(ctx, http.MethodGet, ip, port, "/status", nil, http.StatusOK)
}

func Pause(ctx context.Context, ip string, port int32, deadline time.Duration) (*Status, error) {
	body, err := json.Marshal(map[string]float64{"deadline_seconds": deadline.Seconds()})
	if err != nil {
		return nil, err
	}
	return call(ctx, http.MethodPost, ip, port, "/pause", body, http.StatusAccepted)
}

func call(ctx context.Context, method, ip string, port int32, path string, body []byte, want int) (*Status, error) {
	url := "http://" + net.JoinHostPort(ip, strconv.Itoa(int(port))) + path
	request, err := http.NewRequestWithContext(ctx, method, url, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	response, err := client.Do(request)
	if err != nil {
		return nil, err
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != want {
		return nil, fmt.Errorf("agent answered %s", response.Status)
	}
	status := &Status{}
	if err := json.NewDecoder(io.LimitReader(response.Body, 64<<10)).Decode(status); err != nil {
		return nil, err
	}
	return status, nil
}
