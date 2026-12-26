package agent

import (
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

type Status struct {
	TaskID string `json:"task_id"`
	Epoch  int64  `json:"epoch"`
	State  string `json:"state"`
	Step   *int64 `json:"step"`
	Detail string `json:"detail"`
}

var client = &http.Client{Timeout: 2 * time.Second}

func GetStatus(ctx context.Context, ip string, port int32) (*Status, error) {
	url := "http://" + net.JoinHostPort(ip, strconv.Itoa(int(port))) + "/status"
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	response, err := client.Do(request)
	if err != nil {
		return nil, err
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("agent answered %s", response.Status)
	}
	status := &Status{}
	return status, json.NewDecoder(io.LimitReader(response.Body, 64<<10)).Decode(status)
}
