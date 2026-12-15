package broker

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"sync"
	"sync/atomic"
	"time"

	"github.com/alihojaty/reliable-deposit-processor/pkg/domain"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"go.uber.org/zap"
)

const (
	StreamDeposits       = "DEPOSITS"
	SubjectDepositEvents = "deposits.events"

	StreamDepositsDLQ  = "DEPOSITS_DLQ"
	SubjectDepositsDLQ = "deposits.dlq"

	ConsumerDurableName = "deposits_processor"

	DeduplicationWindow = 10 * time.Minute
	DefaultAckWait      = 15 * time.Second

	// Stream retention. Without it the streams grow until the NATS disk is full. MaxAge must stay
	// far above any expected consumer outage (consumer lag is alerted on long before it).
	//
	// No MaxBytes on purpose: JetStream reserves a stream's MaxBytes up front against the server's
	// storage limit, so a byte cap larger than the free disk prevents the stream from being created
	// at all. Total disk use is bounded by JetStream's own store limit (max_file_store, 75% of the
	// disk by default); when it is reached publishes fail (503 at the gateway) instead of deleting
	// unconsumed deposits.
	DepositsMaxAge = 7 * 24 * time.Hour
	DLQMaxAge      = 30 * 24 * time.Hour
)

type Broker interface {
	PublishDeposit(ctx context.Context, eventID string, payload []byte) (*jetstream.PubAck, error)
	PublishDepositAsync(eventID string, payload []byte) (jetstream.PubAckFuture, error)
	PublishAsyncComplete() <-chan struct{}
	PublishDLQ(ctx context.Context, dlqMsg domain.DLQMessage) error
	CreateOrUpdateDepositConsumer(ctx context.Context, maxAckPending int) (jetstream.Consumer, error)
	CreateOrUpdateDepositConsumerWithAckWait(ctx context.Context, maxAckPending int, ackWait time.Duration) (jetstream.Consumer, error)
	Close()
}

type NATSBroker struct {
	nc     *nats.Conn
	js     jetstream.JetStream
	logger *zap.Logger

	mu                 sync.Mutex
	reconnecting       atomic.Bool
	reconnectPending   atomic.Bool
	onReconnectHooks   []func(ctx context.Context)
	hasConsumerConfig  bool
	savedMaxAckPending int
	savedAckWait       time.Duration
}

// AuthOptions returns the NATS connect options for username/password authentication, or no
// options when user is empty (anonymous connection, local development only).
func AuthOptions(user, password string) []nats.Option {
	if user == "" {
		return nil
	}
	return []nats.Option{nats.UserInfo(user, password)}
}

// RedactURL hides any password embedded in a connection URL before it is logged.
func RedactURL(raw string) string {
	if u, err := url.Parse(raw); err == nil {
		return u.Redacted()
	}
	return "<unparseable url>"
}

// NewNATSBroker connects to NATS (retrying until ctx is done) and provisions the streams.
// extraOpts are appended to the default connect options, e.g. AuthOptions(user, password).
func NewNATSBroker(ctx context.Context, natsURL string, logger *zap.Logger, extraOpts ...nats.Option) (*NATSBroker, error) {
	b := &NATSBroker{
		logger: logger,
	}

	backoff := 500 * time.Millisecond
	const maxBackoff = 5 * time.Second

	connectOpts := append([]nats.Option{
		nats.Name("reliable-deposit-processor"),
		nats.Timeout(5 * time.Second),
		nats.MaxReconnects(-1),
		nats.ReconnectWait(1 * time.Second),
		nats.DisconnectErrHandler(func(_ *nats.Conn, err error) {
			logger.Warn("Temporary failure",
				zap.String("component", "nats_broker"),
				zap.String("event", "disconnected from NATS"),
				zap.Error(err),
			)
		}),
		nats.ReconnectHandler(func(nc *nats.Conn) {
			logger.Info("Reconnected to Message Broker", zap.String("url", nc.ConnectedUrlRedacted()))
			go b.handleReconnected()
		}),
	}, extraOpts...)

	for attempt := 1; ; attempt++ {
		nc, err := nats.Connect(natsURL, connectOpts...)
		if err == nil {
			js, jsErr := jetstream.New(nc, jetstream.WithPublishAsyncMaxPending(65536))
			if jsErr == nil {
				b.nc = nc
				b.js = js
				setupCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
				streamErr := b.setupStreams(setupCtx)
				cancel()
				if streamErr == nil {
					logger.Info("Connected to Message Broker")
					return b, nil
				}
				err = streamErr
			} else {
				err = jsErr
			}
			nc.Close()
		}

		logger.Warn("Waiting for NATS JetStream broker to become ready",
			zap.String("nats_url", RedactURL(natsURL)),
			zap.Int("attempt", attempt),
			zap.Duration("retry_in", backoff),
			zap.Error(err),
		)

		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("failed to connect to NATS server before context canceled: %w", err)
		case <-time.After(backoff):
			backoff *= 2
			if backoff > maxBackoff {
				backoff = maxBackoff
			}
		}
	}
}

func (b *NATSBroker) OnReconnect(fn func(ctx context.Context)) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.onReconnectHooks = append(b.onReconnectHooks, fn)
}

func (b *NATSBroker) handleReconnected() {
	b.reconnectPending.Store(true)
	if !b.reconnecting.CompareAndSwap(false, true) {
		return
	}
	defer b.reconnecting.Store(false)

	for b.reconnectPending.Swap(false) {
		b.mu.Lock()
		hasConsumer := b.hasConsumerConfig
		maxAck := b.savedMaxAckPending
		ackWait := b.savedAckWait
		hooks := append([]func(ctx context.Context){}, b.onReconnectHooks...)
		b.mu.Unlock()

		for attempt := 1; attempt <= 10; attempt++ {
			if !b.IsConnected() {
				break
			}
			reconnCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			err := b.setupStreams(reconnCtx)
			if err == nil && hasConsumer && len(hooks) == 0 {
				_, err = b.CreateOrUpdateDepositConsumerWithAckWait(reconnCtx, maxAck, ackWait)
			}
			cancel()

			if err == nil {
				for _, hook := range hooks {
					hookCtx, hCancel := context.WithTimeout(context.Background(), 10*time.Second)
					hook(hookCtx)
					hCancel()
				}
				break
			}

			b.logger.Warn("Retrying stream/consumer provisioning after NATS reconnect",
				zap.Int("attempt", attempt),
				zap.Error(err),
			)
			time.Sleep(500 * time.Millisecond)
		}
	}
}

func (b *NATSBroker) setupStreams(ctx context.Context) error {
	_, err := b.js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name:       StreamDeposits,
		Subjects:   []string{SubjectDepositEvents},
		Storage:    jetstream.FileStorage,
		Duplicates: DeduplicationWindow,
		MaxAge:     DepositsMaxAge,
		Discard:    jetstream.DiscardNew,
	})
	if err != nil {
		return fmt.Errorf("failed to create or update %s stream: %w", StreamDeposits, err)
	}

	_, err = b.js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name:       StreamDepositsDLQ,
		Subjects:   []string{SubjectDepositsDLQ},
		Storage:    jetstream.FileStorage,
		Duplicates: DeduplicationWindow,
		MaxAge:     DLQMaxAge,
		Discard:    jetstream.DiscardNew,
	})
	if err != nil {
		return fmt.Errorf("failed to create or update %s stream: %w", StreamDepositsDLQ, err)
	}

	return nil
}

func (b *NATSBroker) CreateOrUpdateDepositConsumer(ctx context.Context, maxAckPending int) (jetstream.Consumer, error) {
	return b.CreateOrUpdateDepositConsumerWithAckWait(ctx, maxAckPending, DefaultAckWait)
}

func (b *NATSBroker) CreateOrUpdateDepositConsumerWithAckWait(
	ctx context.Context,
	maxAckPending int,
	ackWait time.Duration,
) (jetstream.Consumer, error) {
	if maxAckPending <= 0 {
		maxAckPending = 100
	}
	if ackWait <= 0 {
		ackWait = DefaultAckWait
	}

	b.mu.Lock()
	b.hasConsumerConfig = true
	b.savedMaxAckPending = maxAckPending
	b.savedAckWait = ackWait
	b.mu.Unlock()

	consumer, err := b.js.CreateOrUpdateConsumer(ctx, StreamDeposits, jetstream.ConsumerConfig{
		Durable:       ConsumerDurableName,
		FilterSubject: SubjectDepositEvents,
		AckPolicy:     jetstream.AckExplicitPolicy,
		AckWait:       ackWait,
		MaxDeliver:    -1,
		MaxAckPending: maxAckPending,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to create or update durable consumer %s: %w", ConsumerDurableName, err)
	}

	return consumer, nil
}

// PublishDeposit uses JetStream async pipelining under the hood while synchronously
// awaiting the durable PubAck before returning to the caller.
func (b *NATSBroker) PublishDeposit(ctx context.Context, eventID string, payload []byte) (*jetstream.PubAck, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	var opts []jetstream.PublishOpt
	if eventID != "" {
		opts = append(opts, jetstream.WithMsgID(eventID))
	}

	future, err := b.js.PublishAsync(SubjectDepositEvents, payload, opts...)
	if err != nil {
		return nil, fmt.Errorf("failed to publish deposit event (id=%s): %w", eventID, err)
	}

	select {
	case ack := <-future.Ok():
		return ack, nil
	case pubErr := <-future.Err():
		return nil, fmt.Errorf("failed to publish deposit event (id=%s): %w", eventID, pubErr)
	case <-ctx.Done():
		return nil, fmt.Errorf("failed to publish deposit event (id=%s): %w", eventID, ctx.Err())
	}
}

func (b *NATSBroker) PublishDepositAsync(eventID string, payload []byte) (jetstream.PubAckFuture, error) {
	var opts []jetstream.PublishOpt
	if eventID != "" {
		opts = append(opts, jetstream.WithMsgID(eventID))
	}
	return b.js.PublishAsync(SubjectDepositEvents, payload, opts...)
}

func (b *NATSBroker) PublishAsyncComplete() <-chan struct{} {
	return b.js.PublishAsyncComplete()
}

func (b *NATSBroker) PublishDLQ(ctx context.Context, dlqMsg domain.DLQMessage) error {
	data, err := json.Marshal(dlqMsg)
	if err != nil {
		return fmt.Errorf("failed to marshal DLQ message: %w", err)
	}

	var opts []jetstream.PublishOpt
	if dlqMsg.SourceStream != "" && dlqMsg.StreamSequence > 0 {
		dlqMsgID := fmt.Sprintf("dlq-%s-%d", dlqMsg.SourceStream, dlqMsg.StreamSequence)
		opts = append(opts, jetstream.WithMsgID(dlqMsgID))
	} else if dlqMsg.EventID != "" {
		opts = append(opts, jetstream.WithMsgID("dlq-evt-"+dlqMsg.EventID))
	}

	_, err = b.js.Publish(ctx, SubjectDepositsDLQ, data, opts...)
	if err != nil {
		return fmt.Errorf("failed to publish message to %s: %w", StreamDepositsDLQ, err)
	}

	return nil
}

func (b *NATSBroker) JetStream() jetstream.JetStream {
	return b.js
}

func (b *NATSBroker) Close() {
	if b.nc != nil {
		if b.js != nil {
			select {
			case <-b.js.PublishAsyncComplete():
			case <-time.After(1 * time.Second):
			}
		}
		_ = b.nc.FlushTimeout(2 * time.Second)
		b.nc.Close()
		b.logger.Info("Message Broker connection closed")
	}
}

type QueueStats struct {
	StreamTotalMsgs uint64 `json:"stream_total_msgs"`
	DLQTotalMsgs    uint64 `json:"dlq_total_msgs"`
	ConsumerPending uint64 `json:"consumer_pending"`
	AckFloorSeq     uint64 `json:"ack_floor_seq"`
	NextSequence    uint64 `json:"next_sequence"`
}

func (b *NATSBroker) GetQueueStats(ctx context.Context) (QueueStats, error) {
	var stats QueueStats

	if s, err := b.js.Stream(ctx, StreamDeposits); err == nil {
		if info, err := s.Info(ctx); err == nil {
			stats.StreamTotalMsgs = info.State.Msgs
		}
		if c, err := s.Consumer(ctx, ConsumerDurableName); err == nil {
			if cInfo, err := c.Info(ctx); err == nil {
				stats.ConsumerPending = cInfo.NumPending + uint64(cInfo.NumAckPending)
				stats.AckFloorSeq = cInfo.AckFloor.Stream
				if stats.ConsumerPending > 0 {
					stats.NextSequence = cInfo.AckFloor.Stream + 1
				}
			}
		}
	}

	if dlq, err := b.js.Stream(ctx, StreamDepositsDLQ); err == nil {
		if info, err := dlq.Info(ctx); err == nil {
			stats.DLQTotalMsgs = info.State.Msgs
		}
	}

	return stats, nil
}

func (b *NATSBroker) IsConnected() bool {
	return b.nc != nil && b.nc.IsConnected()
}
