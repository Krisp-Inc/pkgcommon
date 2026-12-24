// Needs a .env in the working directory (an empty one is enough), like sqs-timeout_test.go.
package pkgcommon

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

// fakeSQS answers GetQueueUrl and ReceiveMessage and returns the last ReceiveMessage body.
func fakeSQS(t *testing.T) func() map[string]any {
	t.Helper()
	var mu sync.Mutex
	var last map[string]any
	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "application/x-amz-json-1.0")
		switch target := r.Header.Get("X-Amz-Target"); {
		case strings.HasSuffix(target, ".GetQueueUrl"):
			_, _ = io.WriteString(w, `{"QueueUrl":"`+srv.URL+`/1/q"}`)
		case strings.HasSuffix(target, ".ReceiveMessage"):
			got := map[string]any{}
			_ = json.Unmarshal(body, &got)
			mu.Lock()
			last = got
			mu.Unlock()
			_, _ = io.WriteString(w, `{"Messages":[]}`)
		default:
			http.Error(w, "unexpected "+target, http.StatusBadRequest)
		}
	}))
	t.Cleanup(srv.Close)

	none := filepath.Join(t.TempDir(), "none")
	t.Setenv("AWS_ENDPOINT_URL_SQS", srv.URL)
	t.Setenv("AWS_REGION", "us-east-1")
	t.Setenv("AWS_ACCESS_KEY_ID", "test")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "test")
	t.Setenv("AWS_SESSION_TOKEN", "")
	t.Setenv("AWS_PROFILE", "")
	t.Setenv("AWS_CONFIG_FILE", none)
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", none)
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
	t.Setenv("AWS_ACCOUNT_ID", "000000000000")
	return func() map[string]any { mu.Lock(); defer mu.Unlock(); return last }
}

func TestSubscriberReceiveOptions(t *testing.T) {
	cases := []struct {
		name       string
		opts       []SubscriberOption
		max        float64
		visibility any // nil: not sent, so the queue's timeout applies
	}{
		{"defaults", nil, 10, float64(30)},
		{"one message, queue timeout", []SubscriberOption{WithMaxMessages(1), WithQueueVisibilityTimeout()}, 1, nil},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			last := fakeSQS(t)
			s, err := NewSQSSubscriber("q", 1, c.opts...)
			if err != nil {
				t.Fatal(err)
			}
			defer s.cancel()
			if _, err := s.receiveMessages(); err != nil {
				t.Fatal(err)
			}
			got := last()
			if got["MaxNumberOfMessages"] != c.max {
				t.Errorf("MaxNumberOfMessages = %v, want %v", got["MaxNumberOfMessages"], c.max)
			}
			if got["VisibilityTimeout"] != c.visibility {
				t.Errorf("VisibilityTimeout = %v, want %v", got["VisibilityTimeout"], c.visibility)
			}
		})
	}
}

func TestSubscriberRejectsBadMaxMessages(t *testing.T) {
	fakeSQS(t) // a regression that reached the network would return nil, not this error
	for _, n := range []int32{0, 11} {
		if _, err := NewSQSSubscriber("q", 1, WithMaxMessages(n)); err == nil || !strings.Contains(err.Error(), "max messages") {
			t.Errorf("n=%d: err = %v, want a max messages error", n, err)
		}
	}
}
