package agent

import (
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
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
