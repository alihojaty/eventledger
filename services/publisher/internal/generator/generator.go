package generator

import (
	"context"
	"encoding/json"
	"math/rand/v2"
	"sync/atomic"
	"time"

	"github.com/alihojaty/reliable-deposit-processor/pkg/broker"
	"github.com/alihojaty/reliable-deposit-processor/pkg/domain"
	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/shopspring/decimal"
	"go.uber.org/zap"
)

type Publisher struct {
	broker   broker.Broker
	interval time.Duration
	enabled  atomic.Bool
	logger   *zap.Logger
}

func NewPublisher(b broker.Broker, interval time.Duration, enabled bool, logger *zap.Logger) *Publisher {
	if interval <= 0 {
		interval = time.Second
	}
	p := &Publisher{
		broker:   b,
		interval: interval,
		logger:   logger,
	}
	p.enabled.Store(enabled)
	return p
}

func (p *Publisher) IsEnabled() bool {
	return p.enabled.Load()
}

func (p *Publisher) SetEnabled(enable bool) {
	prev := p.enabled.Swap(enable)
	if prev == enable {
		return
	}
	if enable {
		p.logger.Info("Publisher started", zap.String("trigger", "dashboard_live_toggle"), zap.Duration("interval", p.interval))
	} else {
		p.logger.Info("Publisher stopped", zap.String("trigger", "dashboard_live_toggle"))
	}
}

// StartControlListener subscribes to the "control.publisher" subject so the dashboard can toggle
// the generator. Callers must only start it when simulated deposits are explicitly allowed.
func (p *Publisher) StartControlListener(ctx context.Context, natsURL string, extraOpts ...nats.Option) {
	connectOpts := append([]nats.Option{
		nats.Name("reliable-deposit-publisher-control"),
		nats.RetryOnFailedConnect(true),
		nats.MaxReconnects(-1),
		nats.ReconnectWait(2 * time.Second),
	}, extraOpts...)

	go func() {
		backoff := 500 * time.Millisecond
		for {
			ctrlConn, err := nats.Connect(natsURL, connectOpts...)
			if err == nil {
				sub, subErr := ctrlConn.Subscribe("control.publisher", func(msg *nats.Msg) {
					var cmd struct {
						PublishEnabled bool `json:"publish_enabled"`
					}
					if err := json.Unmarshal(msg.Data, &cmd); err == nil {
						p.SetEnabled(cmd.PublishEnabled)
					}
				})
				if subErr == nil {
					<-ctx.Done()
					_ = sub.Drain()
					_ = ctrlConn.Drain()
					ctrlConn.Close()
					return
				}
				ctrlConn.Close()
				err = subErr
			}

			p.logger.Warn("Waiting to attach control listener to NATS", zap.Error(err))
			select {
			case <-ctx.Done():
				return
			case <-time.After(backoff):
				if backoff < 5*time.Second {
					backoff *= 2
				}
			}
		}
	}()
}

func (p *Publisher) Start(ctx context.Context) {
	if p.enabled.Load() {
		p.logger.Info("Publisher started", zap.Duration("interval", p.interval))
	} else {
		p.logger.Info("Publisher is disabled via configuration (PUBLISH_ENABLED=false)")
	}
	defer p.logger.Info("Publisher stopped")

	ticker := time.NewTicker(p.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if p.enabled.Load() {
				p.publishNextSimulatedEvent(ctx)
			}
		}
	}
}

func (p *Publisher) publishNextSimulatedEvent(ctx context.Context) {
	event := p.generateValidEvent()
	payload, err := json.Marshal(event)
	if err != nil {
		p.logger.Error("Failed to marshal deposit event", zap.Error(err))
		return
	}

	const maxAttempts = 3
	backoff := 200 * time.Millisecond

	for attempt := 1; attempt <= maxAttempts; attempt++ {
		pubCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		ack, pubErr := p.broker.PublishDeposit(pubCtx, event.EventID, payload)
		cancel()

		if pubErr == nil {
			p.logger.Info("Deposit event published successfully",
				zap.String("event_id", event.EventID),
				zap.Int("user_id", event.UserID),
				zap.String("currency", event.Currency),
				zap.String("amount", event.Amount.String()),
				zap.Uint64("sequence", ack.Sequence),
				zap.Bool("duplicate", ack.Duplicate),
			)
			return
		}

		p.logger.Warn("Temporary failure publishing deposit event; retrying with same event_id",
			zap.String("event_id", event.EventID),
			zap.Int("attempt", attempt),
			zap.Error(pubErr),
		)

		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
			backoff *= 2
		}
	}

	p.logger.Error("Failed to publish deposit event after max retries",
		zap.String("event_id", event.EventID),
	)
}

func (p *Publisher) generateValidEvent() domain.DepositEvent {
	currencies := []string{domain.CurrencyUSDT, domain.CurrencyBTC, domain.CurrencyIRT}
	currency := currencies[rand.IntN(len(currencies))]
	userID := rand.IntN(domain.MaxUserID-domain.MinUserID+1) + domain.MinUserID

	var amount decimal.Decimal
	switch currency {
	case domain.CurrencyUSDT:
		amount = decimal.NewFromInt(int64(rand.IntN(500) + 10)).Add(decimal.RequireFromString("0.50"))
	case domain.CurrencyBTC:
		sats := rand.IntN(50) + 1
		amount = decimal.NewFromInt(int64(sats)).Div(decimal.NewFromInt(1000))
	case domain.CurrencyIRT:
		amount = decimal.NewFromInt(int64(rand.IntN(10)+1) * 1_000_000)
	}

	return domain.DepositEvent{
		EventID:   uuid.NewString(),
		UserID:    userID,
		Currency:  currency,
		Amount:    amount,
		CreatedAt: time.Now().UTC(),
	}
}
