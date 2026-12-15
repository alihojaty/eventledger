package worker

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/alihojaty/reliable-deposit-processor/pkg/broker"
	"github.com/alihojaty/reliable-deposit-processor/pkg/domain"
	"github.com/alihojaty/reliable-deposit-processor/services/depositor/internal/repository"
	"github.com/nats-io/nats.go/jetstream"
	"go.uber.org/zap"
)

type JetStreamMessage interface {
	Data() []byte
	Ack() error
	NakWithDelay(delay time.Duration) error
}

type JetStreamMetadataProvider interface {
	Subject() string
	Metadata() (*jetstream.MsgMetadata, error)
}

type MetricsRecorder interface {
	IncReceived()
	IncProcessed()
	IncDuplicate()
	IncInvalid()
	IncDLQ()
	IncConflict()
	IncRetried()
	IncUnackedShutdown()
	ObserveProcessingDuration(d time.Duration)
	ObserveEventAge(createdAt time.Time)
}

type noopMetrics struct{}

func (noopMetrics) IncReceived()                            {}
func (noopMetrics) IncProcessed()                           {}
func (noopMetrics) IncDuplicate()                           {}
func (noopMetrics) IncInvalid()                             {}
func (noopMetrics) IncDLQ()                                 {}
func (noopMetrics) IncConflict()                            {}
func (noopMetrics) IncRetried()                             {}
func (noopMetrics) IncUnackedShutdown()                     {}
func (noopMetrics) ObserveProcessingDuration(time.Duration) {}
func (noopMetrics) ObserveEventAge(time.Time)               {}

type Processor struct {
	workCtx       context.Context
	inFlightWg    *sync.WaitGroup
	inFlightCount atomic.Int64
	// gateMu/closed make "register an in-flight message" and "stop accepting" mutually exclusive,
	// so inFlightWg.Add never races with inFlightWg.Wait during shutdown.
	gateMu        sync.Mutex
	closed        bool
	repo          repository.DepositRepository
	broker        broker.Broker
	retryInterval time.Duration
	logger        *zap.Logger
	metrics       MetricsRecorder
}

func NewProcessor(
	workCtx context.Context,
	inFlightWg *sync.WaitGroup,
	repo repository.DepositRepository,
	b broker.Broker,
	retryInterval time.Duration,
	logger *zap.Logger,
	metrics MetricsRecorder,
) *Processor {
	if metrics == nil {
		metrics = noopMetrics{}
	}
	if inFlightWg == nil {
		inFlightWg = &sync.WaitGroup{}
	}
	if retryInterval <= 0 {
		retryInterval = 5 * time.Second
	}

	return &Processor{
		workCtx:       workCtx,
		inFlightWg:    inFlightWg,
		repo:          repo,
		broker:        b,
		retryInterval: retryInterval,
		logger:        logger,
		metrics:       metrics,
	}
}

func (p *Processor) InFlightCount() int64 {
	return p.inFlightCount.Load()
}

// begin registers an in-flight message unless the processor has stopped accepting work.
func (p *Processor) begin() bool {
	p.gateMu.Lock()
	defer p.gateMu.Unlock()
	if p.closed {
		return false
	}
	p.inFlightWg.Add(1)
	p.inFlightCount.Add(1)
	return true
}

// StopAccepting makes every later message be returned to the stream immediately (NAK without
// delay) so another replica processes it. After it returns, waiting on the in-flight WaitGroup is
// safe: no new message can register itself.
func (p *Processor) StopAccepting() {
	p.gateMu.Lock()
	p.closed = true
	p.gateMu.Unlock()
}

func (p *Processor) HandleMessage(workerID int, msg JetStreamMessage) {
	if !p.begin() {
		// Delivered after shutdown began (e.g. still buffered in the client): hand it back now
		// instead of letting it wait for the ack timeout.
		_ = msg.NakWithDelay(0)
		return
	}
	startTime := time.Now()
	defer func() {
		p.metrics.ObserveProcessingDuration(time.Since(startTime))
		p.inFlightCount.Add(-1)
		p.inFlightWg.Done()
	}()

	rawPayload := msg.Data()
	p.metrics.IncReceived()

	p.logger.Info("Message received",
		zap.Int("worker_id", workerID),
		zap.Int("payload_bytes", len(rawPayload)),
	)

	event, err := domain.ParseAndValidateDepositEvent(rawPayload)
	if err != nil {
		var invalidErr *domain.InvalidMessageError
		if errors.As(err, &invalidErr) {
			p.handleInvalidMessage(workerID, msg, rawPayload, invalidErr)
			return
		}
		p.handleInvalidMessage(workerID, msg, rawPayload, domain.NewInvalidMessageError("", err.Error(), err))
		return
	}

	dbCtx, cancel := context.WithTimeout(p.workCtx, 10*time.Second)
	defer cancel()

	err = p.repo.ProcessDeposit(dbCtx, event)
	if err != nil {
		// اگر کانتکست به دلیل اتمام مهلت SHUTDOWN_TIMEOUT لغو شده است، نه Ack بفرست و نه Nak
		if p.workCtx.Err() != nil {
			p.metrics.IncUnackedShutdown()
			p.logger.Warn("Skipping ACK/NAK because shutdown timeout expired",
				zap.Int("worker_id", workerID),
				zap.String("event_id", event.EventID),
			)
			return
		}

		if errors.Is(err, domain.ErrIdempotencyConflict) {
			p.metrics.IncConflict()
			p.moveToDLQ(workerID, msg, rawPayload, event.EventID, "IDEMPOTENCY_CONFLICT",
				"event_id is already recorded with a different user_id, currency or amount; not credited")
			return
		}

		if errors.Is(err, domain.ErrDuplicateEvent) {
			p.metrics.IncDuplicate()
			p.logger.Warn("Duplicate message detected",
				zap.Int("worker_id", workerID),
				zap.String("event_id", event.EventID),
				zap.Int("user_id", event.UserID),
			)
			if ackErr := msg.Ack(); ackErr != nil {
				p.logger.Error("Failed to ACK duplicate message",
					zap.Int("worker_id", workerID),
					zap.String("event_id", event.EventID),
					zap.Error(ackErr),
				)
			}
			return
		}

		p.metrics.IncRetried()
		p.logger.Error("Temporary failure",
			zap.Int("worker_id", workerID),
			zap.String("event_id", event.EventID),
			zap.Error(err),
		)
		p.logger.Info("Retry started",
			zap.Int("worker_id", workerID),
			zap.String("event_id", event.EventID),
			zap.Duration("retry_after", p.retryInterval),
		)

		if nakErr := msg.NakWithDelay(p.retryInterval); nakErr != nil {
			p.logger.Error("Failed to NakWithDelay message after temporary failure",
				zap.Int("worker_id", workerID),
				zap.String("event_id", event.EventID),
				zap.Error(nakErr),
			)
		}
		return
	}

	// اگر در حین Commit مهلت SHUTDOWN_TIMEOUT تمام شده باشد، طبق تسک ۳ نباید ACK ارسال شود
	if p.workCtx.Err() != nil {
		p.metrics.IncUnackedShutdown()
		p.logger.Warn("Shutdown timeout expired before ACK; leaving message unacknowledged for redelivery",
			zap.Int("worker_id", workerID),
			zap.String("event_id", event.EventID),
		)
		return
	}

	p.metrics.ObserveEventAge(event.CreatedAt)
	p.metrics.IncProcessed()

	if err := msg.Ack(); err != nil {
		p.logger.Error("Failed to ACK processed message",
			zap.Int("worker_id", workerID),
			zap.String("event_id", event.EventID),
			zap.Error(err),
		)
		return
	}

	p.logger.Info("Message processed",
		zap.Int("worker_id", workerID),
		zap.String("event_id", event.EventID),
		zap.Int("user_id", event.UserID),
		zap.String("currency", event.Currency),
		zap.String("amount", event.Amount.String()),
	)
}

func (p *Processor) handleInvalidMessage(
	workerID int,
	msg JetStreamMessage,
	rawPayload []byte,
	invalidErr *domain.InvalidMessageError,
) {
	p.metrics.IncInvalid()
	p.moveToDLQ(workerID, msg, rawPayload, invalidErr.EventID, "VALIDATION_ERROR", invalidErr.Reason)
}

// moveToDLQ publishes the message to the dead-letter stream and only then acknowledges it. If the
// DLQ publish fails the message is NAKed so it is retried instead of being lost.
func (p *Processor) moveToDLQ(
	workerID int,
	msg JetStreamMessage,
	rawPayload []byte,
	eventID, errorCode, reason string,
) {
	sourceStream := broker.StreamDeposits
	subject := broker.SubjectDepositEvents
	var streamSeq uint64

	if metaProvider, ok := msg.(JetStreamMetadataProvider); ok {
		if subj := metaProvider.Subject(); subj != "" {
			subject = subj
		}
		if meta, err := metaProvider.Metadata(); err == nil && meta != nil {
			if meta.Stream != "" {
				sourceStream = meta.Stream
			}
			streamSeq = meta.Sequence.Stream
		}
	}

	logMessage := "Invalid message"
	if errorCode == "IDEMPOTENCY_CONFLICT" {
		logMessage = "Idempotency conflict: event_id reused with a different payload"
	}
	p.logger.Warn(logMessage,
		zap.Int("worker_id", workerID),
		zap.String("event_id", eventID),
		zap.String("error_code", errorCode),
		zap.String("source_stream", sourceStream),
		zap.String("subject", subject),
		zap.Uint64("stream_sequence", streamSeq),
		zap.String("reason", reason),
	)

	dlqPayload := domain.DLQMessage{
		EventID:        eventID,
		ErrorCode:      errorCode,
		SourceStream:   sourceStream,
		Subject:        subject,
		StreamSequence: streamSeq,
		OriginalEvent:  string(rawPayload),
		Reason:         reason,
		Timestamp:      time.Now().UTC(),
	}

	dlqCtx, cancel := context.WithTimeout(p.workCtx, 5*time.Second)
	defer cancel()

	if err := p.broker.PublishDLQ(dlqCtx, dlqPayload); err != nil {
		p.metrics.IncRetried()
		p.logger.Error("Temporary failure",
			zap.Int("worker_id", workerID),
			zap.String("reason", "failed to publish message to DLQ"),
			zap.String("error_code", errorCode),
			zap.Error(err),
		)
		p.logger.Info("Retry started",
			zap.Int("worker_id", workerID),
			zap.Duration("retry_after", p.retryInterval),
		)
		_ = msg.NakWithDelay(p.retryInterval)
		return
	}

	if err := msg.Ack(); err != nil {
		p.logger.Error("Failed to ACK message after moving to DLQ",
			zap.Int("worker_id", workerID),
			zap.Error(err),
		)
		return
	}

	p.metrics.IncDLQ()
	p.logger.Info("Message moved to DLQ",
		zap.Int("worker_id", workerID),
		zap.String("event_id", eventID),
		zap.String("error_code", errorCode),
		zap.String("source_stream", sourceStream),
		zap.Uint64("stream_sequence", streamSeq),
		zap.String("reason", reason),
	)
}
