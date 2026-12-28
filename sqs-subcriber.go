package pkgcommon

import (
	"context"
	"fmt"
	"log"
	"os"
	"path"
	"runtime"
	"runtime/debug"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
)

func init() {
	log.SetFlags(log.LstdFlags | log.Lshortfile)
	LoadEnvFile()
}

func isProductionEnv() bool {
	env := messagingEnv()
	return env == "prod" || env == "production"
}

const (
	maxWorkers        = 100
	maxMessages       = 10
	waitTimeSeconds   = 20
	visibilityTimeout = 30
)

// SQSSubscriber provides a worker pool for processing SQS messages
type SQSSubscriber struct {
	client      *sqs.Client
	queueURL    *string
	workerCount int
	handlers    []MessageHandler
	wg          sync.WaitGroup
	ctx         context.Context
	cancel      context.CancelFunc
	started     bool
	mu          sync.Mutex

	maxMessages       int32
	visibilityTimeout int32 // 0 sends none, so the queue's own timeout applies
	pollHook          func()
}

// SubscriberOption changes how a subscriber receives; without options it takes 10 messages with a 30 s visibility timeout.
type SubscriberOption func(*SQSSubscriber)

// WithMaxMessages sets how many messages one receive takes, 1 to 10. Slow handlers want 1, so a batch does not wait out its timeout.
func WithMaxMessages(n int32) SubscriberOption {
	return func(s *SQSSubscriber) { s.maxMessages = n }
}

// WithQueueVisibilityTimeout uses the queue's visibility timeout instead of 30 s; it must outlast the slowest handler.
func WithQueueVisibilityTimeout() SubscriberOption {
	return func(s *SQSSubscriber) { s.visibilityTimeout = 0 }
}

// WithPollHook calls hook each time a receive returns, with or without an error, so a health check can tell a live poll loop from a stuck one.
// A goroutine does not poll while it handles messages, and a call does not mean the receive worked.
// Every worker goroutine calls it, so it must be safe for concurrent use and must not block, panic or call Stop.
func WithPollHook(hook func()) SubscriberOption {
	return func(s *SQSSubscriber) { s.pollHook = hook }
}

// deleteTimeout covers the SDK's retries of one delete; Stop() waits up to this long for a delete in flight.
var deleteTimeout = 10 * time.Second

// MessageHandler defines the function signature for processing SQS messages.
// A panic counts as a returned error. These still end the process: a panic in a goroutine the handler starts,
// a Go fatal error (for example concurrent map access), os.Exit and log.Fatal.
type MessageHandler func(msg *types.Message) error

func NewSQSSubscriber(queueName string, workerCount int, opts ...SubscriberOption) (*SQSSubscriber, error) {
	if workerCount <= 0 || workerCount > maxWorkers {
		return nil, fmt.Errorf("worker count must be between 1 and %d", maxWorkers)
	}
	s := &SQSSubscriber{workerCount: workerCount, maxMessages: maxMessages, visibilityTimeout: visibilityTimeout}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	if s.maxMessages < 1 || s.maxMessages > maxMessages {
		return nil, fmt.Errorf("max messages must be between 1 and %d", maxMessages)
	}

	cfg, err := config.LoadDefaultConfig(context.Background())
	if err != nil {
		return nil, err
	}

	client := sqs.NewFromConfig(cfg)
	ctx, cancel := context.WithCancel(context.Background())

	if !isProductionEnv() {
		queueName = fmt.Sprintf("%s_%s", messagingEnv(), queueName)
	}

	accountID := os.Getenv("AWS_ACCOUNT_ID")
	if accountID == "" {
		cancel()
		return nil, fmt.Errorf("AWS_ACCOUNT_ID environment variable is required")
	}

	urlCtx, urlCancel := context.WithTimeout(ctx, sqsCallTimeout)
	defer urlCancel()

	result, err := client.GetQueueUrl(urlCtx, &sqs.GetQueueUrlInput{
		QueueOwnerAWSAccountId: &accountID,
		QueueName:              &queueName,
	})
	if err != nil {
		cancel()
		return nil, err
	}

	s.client, s.queueURL, s.ctx, s.cancel = client, result.QueueUrl, ctx, cancel
	return s, nil
}

func (s *SQSSubscriber) AddHandler(handler MessageHandler) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if handler == nil {
		return
	}
	s.handlers = append(s.handlers, handler)
}

func (s *SQSSubscriber) Start() {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.started {
		return // Already started
	}

	if len(s.handlers) == 0 {
		log.Println("Warning: No message handlers registered")
	}

	for i := 0; i < s.workerCount; i++ {
		s.wg.Add(1)
		go s.startWorker()
	}
	s.started = true
}

func (s *SQSSubscriber) Stop() {
	s.mu.Lock()
	defer s.mu.Unlock()

	if !s.started {
		return
	}

	s.cancel()
	s.wg.Wait()
	s.started = false
}

func (s *SQSSubscriber) Close() error {
	s.Stop()
	// Any additional cleanup if needed
	return nil
}

func (s *SQSSubscriber) startWorker() {
	defer s.wg.Done()

	for {
		select {
		case <-s.ctx.Done():
			log.Println("Worker shutting down gracefully")
			return
		default:
			messages, err := s.receiveMessages()
			if err != nil {
				log.Printf("Error receiving messages: %v", err)
				select {
				case <-s.ctx.Done():
					return
				case <-time.After(time.Second):
					continue
				}
			}

			for _, msg := range messages.Messages {
				select {
				case <-s.ctx.Done():
					return
				default:
					s.processMessage(&msg)
				}
			}
		}
	}
}

func (s *SQSSubscriber) receiveMessages() (*sqs.ReceiveMessageOutput, error) {
	// Deadline per call, derived from s.ctx so Stop() still cancels it.
	ctx, cancel := context.WithTimeout(s.ctx, sqsCallTimeout)
	defer cancel()

	out, err := s.client.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{
		AttributeNames: []types.QueueAttributeName{
			types.QueueAttributeNameAll,
		},
		MessageAttributeNames: []string{
			"All",
		},
		QueueUrl:            s.queueURL,
		MaxNumberOfMessages: s.maxMessages,
		WaitTimeSeconds:     waitTimeSeconds,
		VisibilityTimeout:   s.visibilityTimeout,
	})
	if s.pollHook != nil {
		s.pollHook()
	}
	return out, err
}

// runHandlers reports whether every handler succeeded.
func (s *SQSSubscriber) runHandlers(msg *types.Message) (ok bool) {
	returned := false // recover() alone misses runtime.Goexit and, with GODEBUG=panicnil=1, panic(nil)
	defer func() {
		if returned {
			return
		}
		defer func() { _ = recover() }() // a log writer that panics must not end the process either
		log.Printf("Panic in message handler: %s: %s\n%s", s.logRef(msg), panicReason(recover()), debug.Stack())
	}()

	for _, handler := range s.handlers {
		if err := handler(msg); err != nil {
			log.Printf("Error processing message: %s: %q", s.logRef(msg), err)
			returned = true
			return false
		}
	}
	returned = true
	return true
}

// logRef names a message in logs without its content.
func (s *SQSSubscriber) logRef(msg *types.Message) string {
	return fmt.Sprintf("queue=%s message=%s", path.Base(aws.ToString(s.queueURL)), aws.ToString(msg.MessageId))
}

// panicReason gives only the type of a non-runtime panic value: the value can carry message content.
func panicReason(r any) string {
	if r == nil {
		return "runtime.Goexit or panic(nil)"
	}
	if err, ok := r.(runtime.Error); ok {
		return err.Error()
	}
	return fmt.Sprintf("%T", r)
}

func (s *SQSSubscriber) processMessage(msg *types.Message) {
	// If message was processed successfully, delete it
	if s.runHandlers(msg) {
		if msg.ReceiptHandle != nil {
			// Not cancelled by Stop(): the work is done, so a skipped delete would only run it again.
			ctx, cancel := context.WithTimeout(context.WithoutCancel(s.ctx), deleteTimeout)
			_, err := s.client.DeleteMessage(ctx, &sqs.DeleteMessageInput{
				QueueUrl:      s.queueURL,
				ReceiptHandle: msg.ReceiptHandle,
			})
			cancel()
			if err != nil {
				log.Printf("Error deleting message: %s: %q", s.logRef(msg), err)
			}
		}
	}
}
