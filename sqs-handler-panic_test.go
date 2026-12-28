// Needs a .env in the working directory (an empty one is enough), like sqs-timeout_test.go.
package pkgcommon

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	awsv2 "github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
)

const secretBody = "jane@example.com"

// startOnBatches starts one worker on a queue that serves each batch of message ids once, then stays empty.
// deleted returns the ids deleted so far.
func startOnBatches(t *testing.T, handler MessageHandler, batches ...[]string) (s *SQSSubscriber, deleted func() []string) {
	t.Helper()
	var mu sync.Mutex
	var gone []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/x-amz-json-1.0")
		mu.Lock()
		defer mu.Unlock()
		if strings.HasSuffix(r.Header.Get("X-Amz-Target"), ".DeleteMessage") {
			var in struct{ ReceiptHandle string }
			_ = json.NewDecoder(r.Body).Decode(&in)
			gone = append(gone, in.ReceiptHandle)
			_, _ = io.WriteString(w, `{}`)
			return
		}
		msgs := []map[string]string{}
		if len(batches) > 0 {
			for _, id := range batches[0] {
				msgs = append(msgs, map[string]string{
					"MessageId": id, "ReceiptHandle": id, "Body": secretBody,
					"MD5OfBody": fmt.Sprintf("%x", md5.Sum([]byte(secretBody))),
				})
			}
			batches = batches[1:]
		} else {
			time.Sleep(10 * time.Millisecond)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"Messages": msgs})
	}))
	t.Cleanup(srv.Close)

	ctx, cancel := context.WithCancel(context.Background())
	s = subscriberFor(ctx, srv.URL)
	s.cancel, s.workerCount, s.handlers = cancel, 1, []MessageHandler{handler}
	s.Start()
	return s, func() []string { mu.Lock(); defer mu.Unlock(); return append([]string(nil), gone...) }
}

func captureLog(t *testing.T, w io.Writer) {
	t.Helper()
	old := log.Writer()
	log.SetOutput(w)
	t.Cleanup(func() { log.SetOutput(old) })
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for end := time.Now().Add(5 * time.Second); !cond(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}

func mustStop(t *testing.T, s *SQSSubscriber) {
	t.Helper()
	done := make(chan struct{})
	go func() { defer close(done); s.Stop() }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Stop() still blocked after 5s")
	}
}

const panicLine = "Panic in message handler: queue=q message=bad: "

func TestFailedMessageIsKeptAndWorkerGoesOn(t *testing.T) {
	cases := []struct {
		name    string
		handler func(*types.Message) error
		logged  string // a line that starts with panicLine also needs this file in its stack
	}{
		{"returned error", func(*types.Message) error { return errors.New("nope") }, `Error processing message: queue=q message=bad: "nope"`},
		{"runtime error", func(*types.Message) error { var m map[string]int; m["x"] = 1; return nil }, panicLine + "assignment to entry in nil map"},
		{"value with message content", func(m *types.Message) error { panic("bad " + *m.Body) }, panicLine + "string\n"},
		{"error with message content", func(m *types.Message) error { panic(errors.New(*m.Body)) }, panicLine + "*errors.errorString\n"},
		{"http.ErrAbortHandler", func(*types.Message) error { panic(http.ErrAbortHandler) }, panicLine + "*errors.errorString\n"},
		{"nil", func(*types.Message) error { panic(nil) }, panicLine + new(runtime.PanicNilError).Error()},
		{"nil, panicnil=1", func(*types.Message) error { panic(nil) }, panicLine + "runtime.Goexit or panic(nil)"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if strings.HasSuffix(c.name, "panicnil=1") {
				t.Setenv("GODEBUG", "panicnil=1")
			}
			var out bytes.Buffer
			captureLog(t, &out)
			s, deleted := startOnBatches(t, func(m *types.Message) error {
				if *m.MessageId == "bad" {
					return c.handler(m)
				}
				return nil
			}, []string{"bad", "good"}, []string{"later"})
			waitFor(t, "the next poll's message", func() bool { return len(deleted()) >= 2 })
			mustStop(t, s)

			if got := deleted(); !reflect.DeepEqual(got, []string{"good", "later"}) {
				t.Errorf("deleted %v, want [good later]", got)
			}
			if !strings.Contains(out.String(), c.logged) {
				t.Errorf("log has no %q:\n%s", c.logged, out.String())
			}
			wantPanics := 0
			if strings.HasPrefix(c.logged, panicLine) {
				wantPanics = 1
				if !strings.Contains(out.String(), "sqs-handler-panic_test.go:") {
					t.Errorf("log has no handler stack:\n%s", out.String())
				}
			}
			if got := strings.Count(out.String(), "Panic in message handler"); got != wantPanics {
				t.Errorf("%d panic lines, want %d:\n%s", got, wantPanics, out.String())
			}
			if strings.Contains(out.String(), secretBody) {
				t.Errorf("log leaks the message body:\n%s", out.String())
			}
		})
	}
}

func TestSuccessLogsNoPanic(t *testing.T) {
	var out bytes.Buffer
	captureLog(t, &out)
	s, deleted := startOnBatches(t, func(*types.Message) error { return nil }, []string{"a", "b"})
	waitFor(t, "both deletes", func() bool { return len(deleted()) >= 2 })
	mustStop(t, s)
	if strings.Contains(out.String(), "Panic in message handler") {
		t.Errorf("successful messages logged a panic:\n%s", out.String())
	}
}

// Goexit cannot be recovered: the worker ends, but the message stays and Stop() must not hang.
func TestHandlerGoexitKeepsMessageAndStopReturns(t *testing.T) {
	var out bytes.Buffer
	captureLog(t, &out)
	var calls atomic.Int32
	s, deleted := startOnBatches(t, func(*types.Message) error { calls.Add(1); runtime.Goexit(); return nil }, []string{"bad"})
	waitFor(t, "the handler", func() bool { return calls.Load() == 1 })
	mustStop(t, s)
	if got := deleted(); len(got) != 0 {
		t.Errorf("deleted %v, want none", got)
	}
	if !strings.Contains(out.String(), panicLine+"runtime.Goexit") {
		t.Errorf("Goexit not logged:\n%s", out.String())
	}
}

type panicWriter struct{}

func (panicWriter) Write([]byte) (int, error) { panic("log writer failed") }

func TestHandlerPanicSurvivesPanickingLogger(t *testing.T) {
	captureLog(t, panicWriter{})
	s := subscriberFor(context.Background(), "http://127.0.0.1:1")
	s.handlers = []MessageHandler{func(*types.Message) error { panic("boom") }}
	if s.runHandlers(&types.Message{MessageId: awsv2.String("bad")}) {
		t.Error("a panicking handler was reported as success")
	}
}
