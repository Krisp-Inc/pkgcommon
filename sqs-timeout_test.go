// pkgcommon's init() exits the process when the working directory has no .env
// file; run these with one present (an empty file is enough).
package pkgcommon

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	awsv2 "github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
	awsv1 "github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/aws/credentials"
	"github.com/aws/aws-sdk-go/aws/session"
	sqsv1 "github.com/aws/aws-sdk-go/service/sqs"
)

// hangingSQS accepts connections and never answers, like a socket to a vanished VPC endpoint.
func hangingSQS(t *testing.T) string {
	t.Helper()
	stop := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-stop:
		}
	}))
	// Release the handlers first: Close() waits for them, and they never finish on their own.
	t.Cleanup(func() { close(stop); srv.CloseClientConnections(); srv.Close() })
	return srv.URL
}

func shortSQSTimeout(t *testing.T) {
	t.Helper()
	old := sqsCallTimeout
	sqsCallTimeout = 300 * time.Millisecond
	t.Cleanup(func() { sqsCallTimeout = old })
}

// mustReturn fails the test if call is still blocked after 5s (the bug: it blocked forever).
func mustReturn(t *testing.T, call func() error) {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- call() }()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("expected a timeout error, got nil")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("SQS call still blocked after 5s; no deadline applied")
	}
}

func TestReceiveMessagesTimesOut(t *testing.T) {
	url := hangingSQS(t)
	shortSQSTimeout(t)
	sess := session.Must(session.NewSession(&awsv1.Config{
		Region:      awsv1.String("us-east-1"),
		Endpoint:    awsv1.String(url),
		Credentials: credentials.NewStaticCredentials("test", "test", ""),
		MaxRetries:  awsv1.Int(0),
	}))
	svc := sqsv1.New(sess)
	mustReturn(t, func() error { _, err := ReceiveMessages(svc, url+"/1/q"); return err })
	mustReturn(t, func() error { return DeleteMessage(svc, url+"/1/q", awsv1.String("h")) })
}

func TestSubscriberReceiveTimesOut(t *testing.T) {
	url := hangingSQS(t)
	shortSQSTimeout(t)
	s := subscriberFor(context.Background(), url)
	mustReturn(t, func() error { _, err := s.receiveMessages(); return err })
}

// subscriberFor builds a subscriber against url without NewSQSSubscriber's queue lookup.
func subscriberFor(ctx context.Context, url string) *SQSSubscriber {
	return &SQSSubscriber{
		client: sqs.New(sqs.Options{
			Region:           "us-east-1",
			BaseEndpoint:     awsv2.String(url),
			Credentials:      awsv2.AnonymousCredentials{},
			RetryMaxAttempts: 1,
		}),
		queueURL: awsv2.String(url + "/1/q"),
		ctx:      ctx,
		handlers: []MessageHandler{func(*types.Message) error { return nil }},
	}
}

func TestProcessedMessageIsDeletedAfterStop(t *testing.T) {
	deleted := make(chan string, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		deleted <- r.Header.Get("X-Amz-Target")
		w.Header().Set("Content-Type", "application/x-amz-json-1.0")
		_, _ = io.WriteString(w, `{}`)
	}))
	t.Cleanup(srv.Close)

	ctx, cancel := context.WithCancel(context.Background())
	s := subscriberFor(ctx, srv.URL)
	// Stop() arrives while the handler is still working.
	s.handlers = []MessageHandler{func(*types.Message) error { cancel(); return nil }}
	s.processMessage(&types.Message{ReceiptHandle: awsv2.String("h")})

	select {
	case target := <-deleted:
		if !strings.HasSuffix(target, ".DeleteMessage") {
			t.Fatalf("target = %q, want DeleteMessage", target)
		}
	default:
		t.Fatal("processed message was not deleted, so it would be delivered again")
	}
}

func TestDeleteAfterStopHasItsOwnDeadline(t *testing.T) {
	url := hangingSQS(t)
	old := deleteTimeout
	deleteTimeout = 300 * time.Millisecond
	t.Cleanup(func() { deleteTimeout = old })

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	start := time.Now()
	done := make(chan struct{})
	go func() {
		defer close(done)
		subscriberFor(ctx, url).processMessage(&types.Message{ReceiptHandle: awsv2.String("h")})
	}()
	select {
	case <-done:
		if took := time.Since(start); took < deleteTimeout {
			t.Fatalf("delete returned after %s, before its %s deadline", took, deleteTimeout)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("delete still blocked after 5s; no deadline applied")
	}
}

func TestPollHookRunsOnSuccessAndError(t *testing.T) {
	for name, code := range map[string]int{"success": http.StatusOK, "error": http.StatusBadRequest} {
		t.Run(name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/x-amz-json-1.0")
				w.WriteHeader(code)
				_, _ = io.WriteString(w, `{}`)
			}))
			t.Cleanup(srv.Close)

			polls := 0
			s := subscriberFor(context.Background(), srv.URL)
			WithPollHook(func() { polls++ })(s)
			if _, err := s.receiveMessages(); (err != nil) != (code != http.StatusOK) {
				t.Fatalf("err = %v for http %d", err, code)
			}
			if polls != 1 {
				t.Fatalf("hook ran %d times, want 1", polls)
			}
		})
	}
}
