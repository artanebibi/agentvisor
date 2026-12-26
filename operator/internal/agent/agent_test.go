package agent

import (
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"
)

func serve(t *testing.T, code int, body string) (string, int32) {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/status" {
			t.Errorf("unexpected path %s", r.URL.Path)
		}
		w.WriteHeader(code)
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(server.Close)
	host, port, _ := net.SplitHostPort(server.Listener.Addr().String())
	number, _ := strconv.Atoi(port)
	return host, int32(number)
}

func TestStatusIsRead(t *testing.T) {
	host, port := serve(t, 200, `{"task_id":"a","epoch":3,"state":"running","step":17,"step_abandoned":false}`)
	status, err := GetStatus(t.Context(), host, port)
	if err != nil || status.TaskID != "a" || status.Epoch != 3 || *status.Step != 17 {
		t.Fatalf("got %+v, %v", status, err)
	}
}

func TestStepCanBeMissing(t *testing.T) {
	host, port := serve(t, 200, `{"task_id":"a","epoch":1,"state":"starting","step":null}`)
	status, err := GetStatus(t.Context(), host, port)
	if err != nil || status.Step != nil {
		t.Fatalf("got %+v, %v", status, err)
	}
}

func TestBadAnswersAreErrors(t *testing.T) {
	for code, body := range map[int]string{500: "{}", 200: "not json"} {
		host, port := serve(t, code, body)
		if _, err := GetStatus(t.Context(), host, port); err == nil {
			t.Errorf("no error for %d %q", code, body)
		}
	}
}

func TestPauseSendsTheDeadline(t *testing.T) {
	var got string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		got = r.Method + " " + r.URL.Path + " " + string(body)
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(`{"task_id":"a","epoch":1,"state":"pausing","step":4}`))
	}))
	defer server.Close()
	host, port, _ := net.SplitHostPort(server.Listener.Addr().String())
	number, _ := strconv.Atoi(port)
	status, err := Pause(t.Context(), host, int32(number), 90*time.Second)
	if err != nil || status.State != "pausing" || got != `POST /pause {"deadline_seconds":90}` {
		t.Fatalf("got %q, %+v, %v", got, status, err)
	}
}
