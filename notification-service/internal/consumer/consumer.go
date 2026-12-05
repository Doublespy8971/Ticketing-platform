package consumer

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/segmentio/kafka-go"
	"github.com/ticketing-platform/notification-service/internal/dedup"
	"github.com/ticketing-platform/notification-service/internal/events"
	"github.com/ticketing-platform/notification-service/internal/metrics"
	"github.com/ticketing-platform/notification-service/internal/notify"
)

type MessageReader interface {
	FetchMessage(ctx context.Context) (kafka.Message, error)
	CommitMessages(ctx context.Context, msgs ...kafka.Message) error
	Close() error
}

// TopicChecker verifies whether a Kafka topic exists and returns its partition count.
// Returning (0, nil) or (0, kafka.UnknownTopicOrPartition) indicates the topic does not exist yet.
type TopicChecker interface {
	CheckTopic(ctx context.Context, topic string) (int, error)
}

// KafkaTopicChecker checks Kafka topic metadata directly against configured brokers
// without exposing broker addresses in returned errors.
type KafkaTopicChecker struct {
	Brokers []string
}

// CheckTopic queries Kafka brokers for the topic's partitions.
func (k *KafkaTopicChecker) CheckTopic(ctx context.Context, topic string) (int, error) {
	if len(k.Brokers) == 0 {
		return 0, errors.New("no kafka brokers configured")
	}
	if topic == "" {
		return 0, errors.New("kafka topic cannot be empty")
	}

	dialer := &kafka.Dialer{Timeout: 5 * time.Second}
	for _, broker := range k.Brokers {
		dialCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		conn, err := dialer.DialContext(dialCtx, "tcp", broker)
		cancel()
		if err != nil {
			if ctx.Err() != nil {
				return 0, ctx.Err()
			}
			continue
		}

		if deadline, ok := ctx.Deadline(); ok {
			_ = conn.SetDeadline(deadline)
		} else {
			_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
		}
		partitions, err := conn.ReadPartitions(topic)
		_ = conn.Close()
		if err != nil {
			if isMissingTopicError(err) {
				return 0, kafka.UnknownTopicOrPartition
			}
			if ctx.Err() != nil {
				return 0, ctx.Err()
			}
			continue
		}
		return len(partitions), nil
	}

	return 0, errors.New("cannot query kafka topic metadata")
}

type Consumer struct {
	readerMu        sync.Mutex
	reader          MessageReader
	readerFactory   func() MessageReader
	topic           string
	topicChecker    TopicChecker
	dedup           dedup.Deduplicator
	sender          notify.Sender
	metrics         *metrics.Metrics
	logger          *slog.Logger
	maxAttempts     int
	initialBackoff  time.Duration
	maxBackoff      time.Duration
	maxPollInterval time.Duration

	gateInitialBackoff time.Duration
	gateMaxBackoff     time.Duration
	nowFunc            func() time.Time
	gateJitterFunc     func(time.Duration) time.Duration
	gateWaitFunc       func(ctx context.Context, d time.Duration) bool

	stopping      atomic.Bool
	stopFetchChan chan struct{}

	topicReady            atomic.Bool
	warnMu                sync.Mutex
	lastMissingTopicWarn  time.Time
	lastTransientGateWarn time.Time
}

type Options struct {
	MaxAttempts        int
	InitialBackoff     time.Duration
	MaxBackoff         time.Duration
	MaxPollInterval    time.Duration
	Logger             *slog.Logger
	Topic              string
	TopicChecker       TopicChecker
	ReaderFactory      func() MessageReader
	GateInitialBackoff time.Duration
	GateMaxBackoff     time.Duration
	Now                func() time.Time
	GateJitter         func(time.Duration) time.Duration
	GateWait           func(ctx context.Context, d time.Duration) bool
}

func NewConsumer(
	reader MessageReader,
	d dedup.Deduplicator,
	s notify.Sender,
	m *metrics.Metrics,
	opts Options,
) *Consumer {
	maxAttempts := opts.MaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = 3
	}
	initialBackoff := opts.InitialBackoff
	if initialBackoff < 0 {
		initialBackoff = 200 * time.Millisecond
	}
	maxBackoff := opts.MaxBackoff
	if maxBackoff < initialBackoff {
		maxBackoff = 800 * time.Millisecond
	}
	maxPollInterval := opts.MaxPollInterval
	if maxPollInterval <= 0 {
		maxPollInterval = 300 * time.Second
	}
	gateInitial := opts.GateInitialBackoff
	if gateInitial <= 0 {
		gateInitial = 1 * time.Second
	}
	gateMax := opts.GateMaxBackoff
	if gateMax < gateInitial {
		gateMax = 5 * time.Second
	}
	nowFunc := opts.Now
	if nowFunc == nil {
		nowFunc = time.Now
	}
	jitterFunc := opts.GateJitter
	if jitterFunc == nil {
		jitterFunc = defaultGateJitter(gateMax)
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}

	c := &Consumer{
		reader:             reader,
		readerFactory:      opts.ReaderFactory,
		topic:              opts.Topic,
		topicChecker:       opts.TopicChecker,
		dedup:              d,
		sender:             s,
		metrics:            m,
		logger:             logger,
		maxAttempts:        maxAttempts,
		initialBackoff:     initialBackoff,
		maxBackoff:         maxBackoff,
		maxPollInterval:    maxPollInterval,
		gateInitialBackoff: gateInitial,
		gateMaxBackoff:     gateMax,
		nowFunc:            nowFunc,
		gateJitterFunc:     jitterFunc,
		gateWaitFunc:       opts.GateWait,
		stopFetchChan:      make(chan struct{}),
	}
	// If no topic gate is configured, readiness does not wait on the gate.
	if opts.TopicChecker == nil {
		c.topicReady.Store(true)
	}
	return c
}

func defaultGateJitter(maxBackoff time.Duration) func(time.Duration) time.Duration {
	return func(d time.Duration) time.Duration {
		if d <= 0 {
			return 0
		}
		// Apply bounded jitter in [0.8*d, min(1.2*d, maxBackoff)] so waits never exceed the cap.
		low := (d * 80) / 100
		high := (d * 120) / 100
		if high > maxBackoff {
			high = maxBackoff
		}
		if high <= low {
			return low
		}
		return low + time.Duration(rand.Int64N(int64(high-low)+1))
	}
}

func (c *Consumer) StopFetching() {
	if c.stopping.CompareAndSwap(false, true) {
		close(c.stopFetchChan)
	}
}

// IsTopicReady reports whether the consumer's startup topic gate has passed.
func (c *Consumer) IsTopicReady() bool {
	return c.topicReady.Load()
}

// CloseReader closes the underlying reader if one was initialized.
func (c *Consumer) CloseReader() error {
	c.readerMu.Lock()
	r := c.reader
	c.reader = nil
	c.readerMu.Unlock()
	if r == nil {
		return nil
	}
	return r.Close()
}

func (c *Consumer) getOrInitReader() (MessageReader, error) {
	c.readerMu.Lock()
	defer c.readerMu.Unlock()
	if c.reader != nil {
		return c.reader, nil
	}
	if c.readerFactory == nil {
		return nil, errors.New("consumer reader is not configured")
	}
	r := c.readerFactory()
	if r == nil {
		return nil, errors.New("reader factory returned nil reader")
	}
	c.reader = r
	return c.reader, nil
}

func (c *Consumer) waitInterruptibly(ctx context.Context, d time.Duration) bool {
	if c.gateWaitFunc != nil {
		return c.gateWaitFunc(ctx, d)
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	case <-c.stopFetchChan:
		return false
	}
}

func (c *Consumer) waitForTopicGate(ctx context.Context) bool {
	if c.topicChecker == nil {
		c.topicReady.Store(true)
		return true
	}

	backoff := c.gateInitialBackoff
	for {
		select {
		case <-ctx.Done():
			return false
		case <-c.stopFetchChan:
			return false
		default:
		}
		if c.stopping.Load() {
			return false
		}

		partitions, err := c.topicChecker.CheckTopic(ctx, c.topic)
		if err == nil && partitions > 0 {
			c.topicReady.Store(true)
			c.logger.Info("Kafka topic exists, passing startup topic gate",
				slog.String("topic", c.topic),
				slog.Int("partitions", partitions),
			)
			return true
		}

		if ctx.Err() != nil || c.stopping.Load() {
			return false
		}

		waitDur := c.gateJitterFunc(backoff)
		now := c.nowFunc()
		if err == nil || isMissingTopicError(err) {
			c.warnMu.Lock()
			shouldLog := c.lastMissingTopicWarn.IsZero() || now.Sub(c.lastMissingTopicWarn) >= 30*time.Second
			if shouldLog {
				c.lastMissingTopicWarn = now
			}
			c.warnMu.Unlock()
			if shouldLog {
				c.logger.Warn("Kafka topic does not exist yet, waiting before starting consumer group",
					slog.String("topic", c.topic),
					slog.Int("partitions", partitions),
					slog.Duration("backoff", waitDur),
				)
			}
		} else {
			c.warnMu.Lock()
			shouldLog := c.lastTransientGateWarn.IsZero() || now.Sub(c.lastTransientGateWarn) >= 30*time.Second
			if shouldLog {
				c.lastTransientGateWarn = now
			}
			c.warnMu.Unlock()
			if shouldLog {
				c.logger.Warn("Transient error checking Kafka topic metadata, retrying",
					slog.String("topic", c.topic),
					slog.Duration("backoff", waitDur),
				)
			}
		}

		if !c.waitInterruptibly(ctx, waitDur) {
			return false
		}
		backoff = min(backoff*2, c.gateMaxBackoff)
	}
}

func (c *Consumer) Run(ctx context.Context) error {
	if !c.waitForTopicGate(ctx) {
		return nil
	}
	if ctx.Err() != nil || c.stopping.Load() {
		return nil
	}

	reader, err := c.getOrInitReader()
	if err != nil {
		return err
	}

	fetchBackoff := 500 * time.Millisecond
	maxFetchBackoff := 10 * time.Second

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-c.stopFetchChan:
			return nil
		default:
		}

		if c.stopping.Load() {
			return nil
		}

		// Create a fetch context that cancels if ctx cancels or StopFetching is called
		fetchCtx, fetchCancel := context.WithCancel(ctx)
		go func() {
			select {
			case <-c.stopFetchChan:
				fetchCancel()
			case <-fetchCtx.Done():
			}
		}()

		msg, err := reader.FetchMessage(fetchCtx)
		fetchCancel()

		if err != nil {
			if errors.Is(err, context.Canceled) || ctx.Err() != nil || c.stopping.Load() {
				return nil
			}

			if isMissingTopicError(err) {
				c.warnMu.Lock()
				now := c.nowFunc()
				shouldLog := c.lastMissingTopicWarn.IsZero() || now.Sub(c.lastMissingTopicWarn) >= 30*time.Second
				if shouldLog {
					c.lastMissingTopicWarn = now
				}
				c.warnMu.Unlock()

				if shouldLog {
					c.logger.Warn("Kafka topic missing during fetch, backing off",
						slog.String("topic", c.topic),
						slog.Duration("backoff", fetchBackoff),
					)
				}
			} else {
				c.logger.Warn("Transient Kafka fetch error, backing off",
					slog.String("error", err.Error()),
					slog.Duration("backoff", fetchBackoff),
				)
			}

			timer := time.NewTimer(fetchBackoff)
			select {
			case <-timer.C:
				fetchBackoff = min(fetchBackoff*2, maxFetchBackoff)
				continue
			case <-ctx.Done():
				timer.Stop()
				return nil
			case <-c.stopFetchChan:
				timer.Stop()
				return nil
			}
		}

		// Reset fetch backoff on successful fetch
		fetchBackoff = 500 * time.Millisecond

		if err := c.ProcessMessage(ctx, msg); err != nil {
			if errors.Is(err, context.Canceled) || ctx.Err() != nil || c.stopping.Load() {
				return nil
			}
			c.logger.Warn("Error processing message, continuing", slog.String("error", err.Error()))
		}
	}
}

func (c *Consumer) ProcessMessage(ctx context.Context, msg kafka.Message) (err error) {
	var claimedEventID string

	// Panic recovery: catch panic, log topic/partition/offset and panic type, release claim, commit offset, continue
	defer func() {
		if r := recover(); r != nil {
			c.logger.Error("Panic recovered during message processing, discarding poison pill",
				slog.String("topic", msg.Topic),
				slog.Int("partition", msg.Partition),
				slog.Int64("offset", msg.Offset),
				slog.String("panicType", fmt.Sprintf("%T", r)),
				slog.Any("panic", r),
			)
			c.metrics.RecordEvent("unknown", metrics.OutcomeInvalid)
			if claimedEventID != "" {
				c.releaseClaimFreshContext(claimedEventID, metrics.ReleaseReasonPanic)
			}
			_ = c.commitWithRetry(ctx, msg)
			err = nil // Never terminate process on panic
		}
	}()

	env, err := events.ParseEnvelope(msg.Value)
	if err != nil {
		c.logger.Warn("Invalid record envelope, discarding and committing offset",
			slog.String("topic", msg.Topic),
			slog.Int("partition", msg.Partition),
			slog.Int64("offset", msg.Offset),
			slog.String("error", err.Error()),
		)
		c.metrics.RecordEvent("unknown", metrics.OutcomeInvalid)
		return c.commitWithRetry(ctx, msg)
	}

	if !events.IsHandledEventType(env.EventType) {
		c.metrics.RecordEvent(env.EventType, metrics.OutcomeIgnored)
		return c.commitWithRetry(ctx, msg)
	}

	notif, handled, err := notify.MapEventToNotification(env)
	if err != nil {
		c.logger.Warn("Invalid record payload for handled event, discarding and committing offset",
			slog.String("topic", msg.Topic),
			slog.Int("partition", msg.Partition),
			slog.Int64("offset", msg.Offset),
			slog.String("eventId", env.EventID),
			slog.String("eventType", env.EventType),
			slog.String("error", err.Error()),
		)
		c.metrics.RecordEvent(env.EventType, metrics.OutcomeInvalid)
		return c.commitWithRetry(ctx, msg)
	}

	if !handled || notif == nil {
		c.metrics.RecordEvent(env.EventType, metrics.OutcomeIgnored)
		return c.commitWithRetry(ctx, msg)
	}

	// Extract correlationId from header if missing from envelope
	if notif.CorrelationID == "" {
		for _, h := range msg.Headers {
			if h.Key == "X-Correlation-Id" {
				notif.CorrelationID = string(h.Value)
				break
			}
		}
	}

	// Two-phase deduplication claim: SET <workerId>:IN_PROGRESS NX EX 60
	claimed, err := c.claimWithInterrupt(ctx, env.EventID)
	if err != nil {
		if errors.Is(err, context.Canceled) || ctx.Err() != nil || c.stopping.Load() {
			return err
		}
		c.metrics.RecordRedisError()
		c.logger.Warn("Redis dedup claim failed on initial attempt, retrying with backoff",
			slog.String("eventId", env.EventID),
			slog.String("error", err.Error()),
		)

		claimed, err = c.retryDedupClaim(ctx, env.EventID)
		if err != nil {
			if errors.Is(err, context.Canceled) || ctx.Err() != nil || c.stopping.Load() {
				return err
			}
			c.logger.Error("Redis unavailable for deduplication claim after retrying up to max poll interval, halting consumer to prevent offset loss",
				slog.String("eventId", env.EventID),
				slog.String("eventType", env.EventType),
				slog.String("error", err.Error()),
			)
			// Return error without committing offset
			return err
		}
	}

	if !claimed {
		// Duplicate event (value is "SENT")
		c.metrics.RecordEvent(env.EventType, metrics.OutcomeDuplicate)
		return c.commitWithRetry(ctx, msg)
	}

	claimedEventID = env.EventID

	// Dispatch notification with retry and backoff
	start := time.Now()
	var sendErr error
	backoff := c.initialBackoff

	for attempt := 1; attempt <= c.maxAttempts; attempt++ {
		if ctx.Err() != nil {
			c.releaseClaimFreshContext(claimedEventID, metrics.ReleaseReasonCancelled)
			return ctx.Err()
		}

		sendErr = c.sender.Send(ctx, *notif)
		if sendErr == nil {
			break
		}

		if errors.Is(sendErr, context.Canceled) || ctx.Err() != nil {
			c.releaseClaimFreshContext(claimedEventID, metrics.ReleaseReasonCancelled)
			return ctx.Err()
		}

		if attempt < c.maxAttempts {
			timer := time.NewTimer(backoff)
			select {
			case <-timer.C:
				backoff = min(backoff*2, c.maxBackoff)
			case <-ctx.Done():
				timer.Stop()
				c.releaseClaimFreshContext(claimedEventID, metrics.ReleaseReasonCancelled)
				return ctx.Err()
			case <-c.stopFetchChan:
				timer.Stop()
				c.releaseClaimFreshContext(claimedEventID, metrics.ReleaseReasonCancelled)
				return errors.New("sender retry interrupted by stop fetching")
			}
		}
	}

	if sendErr == nil {
		c.metrics.ObserveSendDuration(time.Since(start).Seconds())
		c.metrics.RecordEvent(env.EventType, metrics.OutcomeSent)

		// Promote from <workerId>:IN_PROGRESS to SENT with full 7-day TTL
		if promErr := c.dedup.Promote(ctx, env.EventID); promErr != nil {
			c.logger.Warn("Failed to promote claim to SENT",
				slog.String("eventId", env.EventID),
				slog.String("error", promErr.Error()),
			)
			c.releaseClaimFreshContext(claimedEventID, metrics.ReleaseReasonCommitError)
			return promErr
		}
		// Claim promoted successfully; no release needed on exit
		claimedEventID = ""

		return c.commitWithRetry(ctx, msg)
	}

	// Sender failed after all attempts: release claim with compare-and-delete
	c.releaseClaimFreshContext(claimedEventID, metrics.ReleaseReasonFailure)
	claimedEventID = ""

	c.metrics.RecordEvent(env.EventType, metrics.OutcomeFailed)
	c.logger.Error("Notification dispatch failed after all retry attempts, committing offset (at-most-once delivery by design)",
		slog.String("eventId", env.EventID),
		slog.String("eventType", env.EventType),
		slog.String("orderId", notif.OrderID),
		slog.Int("attempts", c.maxAttempts),
		slog.String("error", sendErr.Error()),
	)

	return c.commitWithRetry(ctx, msg)
}

func (c *Consumer) releaseClaimFreshContext(eventID, reason string) {
	if eventID == "" {
		return
	}
	releaseCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := c.dedup.Release(releaseCtx, eventID, reason); err != nil {
		c.logger.Warn("Failed to release deduplication claim on exit path",
			slog.String("eventId", eventID),
			slog.String("reason", reason),
			slog.String("error", err.Error()),
		)
	}
}

func (c *Consumer) StopChan() <-chan struct{} {
	return c.stopFetchChan
}

func (c *Consumer) claimWithInterrupt(ctx context.Context, eventID string) (bool, error) {
	claimCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	stopDone := make(chan struct{})
	defer close(stopDone)

	go func() {
		select {
		case <-c.stopFetchChan:
			cancel()
		case <-claimCtx.Done():
		case <-stopDone:
		}
	}()

	return c.dedup.Claim(claimCtx, eventID)
}

func (c *Consumer) getReader() MessageReader {
	c.readerMu.Lock()
	defer c.readerMu.Unlock()
	return c.reader
}

func (c *Consumer) commitWithRetry(ctx context.Context, msg kafka.Message) error {
	backoff := 500 * time.Millisecond
	maxBackoff := 10 * time.Second
	var lastErr error

	for i := 1; i <= 5; i++ {
		r := c.getReader()
		if r == nil {
			return errors.New("consumer reader is closed")
		}
		err := r.CommitMessages(ctx, msg)
		if err == nil {
			return nil
		}
		if errors.Is(err, context.Canceled) || ctx.Err() != nil || c.stopping.Load() {
			return err
		}
		lastErr = err
		c.logger.Warn("Transient Kafka commit error, retrying",
			slog.Int("attempt", i),
			slog.String("error", err.Error()),
			slog.Duration("backoff", backoff),
		)
		timer := time.NewTimer(backoff)
		select {
		case <-timer.C:
			backoff = min(backoff*2, maxBackoff)
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-c.stopFetchChan:
			timer.Stop()
			return errors.New("commit retry interrupted by stop fetching")
		}
	}

	c.logger.Error("Kafka commit failed after 5 retries (safe because SENT key prevents duplicate on redelivery)",
		slog.Int64("offset", msg.Offset),
		slog.String("error", lastErr.Error()),
	)
	return lastErr
}

func (c *Consumer) retryDedupClaim(ctx context.Context, eventID string) (bool, error) {
	deadline := time.Now().Add(c.maxPollInterval)
	backoff := 200 * time.Millisecond
	maxBackoff := 5 * time.Second

	for time.Now().Before(deadline) {
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return false, ctx.Err()
		case <-c.stopFetchChan:
			timer.Stop()
			return false, errors.New("redis dedup claim retry interrupted by stop fetching")
		case <-timer.C:
		}

		claimed, err := c.claimWithInterrupt(ctx, eventID)
		if err == nil {
			return claimed, nil
		}
		if errors.Is(err, context.Canceled) || ctx.Err() != nil || c.stopping.Load() {
			return false, err
		}

		c.metrics.RecordRedisError()
		backoff = min(backoff*2, maxBackoff)
	}

	return false, fmt.Errorf("dedup claim retry timeout reached (%v)", c.maxPollInterval)
}

func min(a, b time.Duration) time.Duration {
	if a < b {
		return a
	}
	return b
}

func isMissingTopicError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, kafka.UnknownTopicOrPartition) {
		return true
	}
	s := strings.ToLower(err.Error())
	return strings.Contains(s, "unknown topic or partition") ||
		strings.Contains(s, "unknown topic") ||
		strings.Contains(s, "does not exist")
}
