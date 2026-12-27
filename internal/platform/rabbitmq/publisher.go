// Package rabbitmq implements a durable AMQP 0-9-1 publisher with publisher
// confirms, mandatory routing verification, bounded timeouts, and safe
// reconnect handling after broker outages.
package rabbitmq

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

var (
	// ErrUnroutable indicates RabbitMQ returned a mandatory message because no
	// queue binding matched the exchange and routing key.
	ErrUnroutable = errors.New("RabbitMQ message was returned as unroutable")
	// ErrPublishNacked indicates RabbitMQ negatively acknowledged a publish.
	ErrPublishNacked = errors.New("RabbitMQ broker negatively acknowledged publication")
	// ErrChannelClosed indicates the AMQP channel closed before confirmation.
	ErrChannelClosed = errors.New("RabbitMQ channel closed before publisher confirmation")
	// ErrConnectionClosed indicates the AMQP connection closed before confirmation.
	ErrConnectionClosed = errors.New("RabbitMQ connection closed before publisher confirmation")
)

// Topology describes the durable exchange, queue, binding, and dead-letter
// resources declared idempotently when the publisher connects.
type Topology struct {
	Exchange      string
	Queue         string
	BindingKey    string
	DLX           string
	DLQ           string
	DLQRoutingKey string
}

// Message describes one persistent notification message to publish.
type Message struct {
	Exchange      string
	RoutingKey    string
	MessageID     string
	CorrelationID string
	Type          string
	ContentType   string
	Body          []byte
	Headers       map[string]any
	Timestamp     time.Time
}

// Publisher publishes persistent messages with broker confirmation and
// unroutable-message detection.
type Publisher interface {
	Publish(ctx context.Context, msg Message) error
	Close() error
}

// ConfirmHandle abstracts a single deferred publisher confirmation.
type ConfirmHandle interface {
	Done() <-chan struct{}
	Acked() bool
}

// Session abstracts an AMQP connection/channel pair with publisher confirms and
// mandatory-return notifications enabled.
type Session interface {
	DeclareTopology(topo Topology) error
	PublishConfirm(ctx context.Context, msg Message) (ConfirmHandle, error)
	Returns() <-chan amqp.Return
	ChannelClosed() <-chan *amqp.Error
	ConnectionClosed() <-chan *amqp.Error
	Close() error
}

// DialFunc opens a fresh Session with the given dial timeout.
type DialFunc func(ctx context.Context, dialTimeout time.Duration) (Session, error)

// Options configures a ConfirmPublisher.
type Options struct {
	URL            string
	Topology       Topology
	DialTimeout    time.Duration
	PublishTimeout time.Duration
	Logger         *slog.Logger
	Dial           DialFunc
}

// ConfirmPublisher publishes persistent AMQP messages sequentially on a single
// confirm-enabled channel protected by a mutex, reconnecting lazily after
// broker outages or channel closures.
type ConfirmPublisher struct {
	mu             sync.Mutex
	topology       Topology
	dialTimeout    time.Duration
	publishTimeout time.Duration
	logger         *slog.Logger
	dial           DialFunc
	session        Session
}

// NewConfirmPublisher validates options and constructs a lazy-connecting
// ConfirmPublisher. The broker URL is never logged or echoed in errors.
func NewConfirmPublisher(opts Options) (*ConfirmPublisher, error) {
	if opts.Dial == nil && opts.URL == "" {
		return nil, errors.New("RabbitMQ URL or custom dialer is required")
	}
	if opts.Topology.Exchange == "" || opts.Topology.Queue == "" || opts.Topology.BindingKey == "" ||
		opts.Topology.DLX == "" || opts.Topology.DLQ == "" || opts.Topology.DLQRoutingKey == "" {
		return nil, errors.New("RabbitMQ topology fields must not be empty")
	}
	if opts.DialTimeout <= 0 || opts.PublishTimeout <= 0 {
		return nil, errors.New("RabbitMQ dial and publish timeouts must be positive")
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	dialFn := opts.Dial
	if dialFn == nil {
		brokerURL := opts.URL
		dialFn = func(ctx context.Context, timeout time.Duration) (Session, error) {
			return dialAMQPSession(ctx, brokerURL, timeout)
		}
	}
	return &ConfirmPublisher{
		topology:       opts.Topology,
		dialTimeout:    opts.DialTimeout,
		publishTimeout: opts.PublishTimeout,
		logger:         logger,
		dial:           dialFn,
	}, nil
}

// EnsureTopology connects if necessary and idempotently declares the configured
// durable exchange, queue, DLX, DLQ, and bindings.
func (p *ConfirmPublisher) EnsureTopology(ctx context.Context) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	_, err := p.ensureSessionLocked(ctx)
	return err
}

// Publish sends msg as a persistent mandatory message and returns nil only
// after RabbitMQ sends a positive publisher confirm with no basic.return.
func (p *ConfirmPublisher) Publish(ctx context.Context, msg Message) error {
	if msg.Exchange == "" || msg.RoutingKey == "" || msg.MessageID == "" || len(msg.Body) == 0 {
		return errors.New("RabbitMQ exchange, routing key, message ID, and body are required")
	}
	if msg.ContentType == "" {
		msg.ContentType = "application/json"
	}
	if msg.Timestamp.IsZero() {
		msg.Timestamp = time.Now().UTC()
	} else {
		msg.Timestamp = msg.Timestamp.UTC()
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	bounded, cancel := context.WithTimeout(ctx, p.publishTimeout)
	defer cancel()

	sess, err := p.ensureSessionLocked(bounded)
	if err != nil {
		return err
	}

	// Drain any stale returns from earlier interrupted calls so they cannot
	// be confused with the current message.
	p.drainReturns(sess.Returns(), "")

	confirm, err := sess.PublishConfirm(bounded, msg)
	if err != nil {
		p.resetSessionLocked()
		return fmt.Errorf("publish RabbitMQ message: %w", err)
	}

	var returned *amqp.Return
	doneCh := confirm.Done()
	returnsCh := sess.Returns()
	chCloseCh := sess.ChannelClosed()
	connCloseCh := sess.ConnectionClosed()

	for {
		select {
		case ret, ok := <-returnsCh:
			if ok && ret.MessageId == msg.MessageID {
				retCopy := ret
				returned = &retCopy
				// Continue waiting briefly for dc.Done() so the confirm sequence
				// stays synchronized before returning ErrUnroutable.
				returnsCh = nil
			} else if ok {
				p.logger.Warn("unexpected RabbitMQ basic.return for different message",
					"returned_message_id", ret.MessageId,
					"reply_code", ret.ReplyCode,
				)
			} else {
				returnsCh = nil
			}
		case <-doneCh:
			if returned == nil {
				if ret := p.drainReturns(sess.Returns(), msg.MessageID); ret != nil {
					returned = ret
				}
			}
			if returned != nil {
				return fmt.Errorf("%w: reply_code=%d reply_text=%q exchange=%q routing_key=%q",
					ErrUnroutable, returned.ReplyCode, returned.ReplyText, msg.Exchange, msg.RoutingKey)
			}
			if !confirm.Acked() {
				return fmt.Errorf("%w: message_id=%s", ErrPublishNacked, msg.MessageID)
			}
			return nil
		case amqpErr := <-chCloseCh:
			p.resetSessionLocked()
			if amqpErr != nil {
				return fmt.Errorf("%w: code=%d reason=%q", ErrChannelClosed, amqpErr.Code, amqpErr.Reason)
			}
			return ErrChannelClosed
		case amqpErr := <-connCloseCh:
			p.resetSessionLocked()
			if amqpErr != nil {
				return fmt.Errorf("%w: code=%d reason=%q", ErrConnectionClosed, amqpErr.Code, amqpErr.Reason)
			}
			return ErrConnectionClosed
		case <-bounded.Done():
			if returned != nil {
				return fmt.Errorf("%w: reply_code=%d reply_text=%q exchange=%q routing_key=%q",
					ErrUnroutable, returned.ReplyCode, returned.ReplyText, msg.Exchange, msg.RoutingKey)
			}
			p.resetSessionLocked()
			return fmt.Errorf("wait for RabbitMQ publisher confirm: %w", bounded.Err())
		}
	}
}

func (p *ConfirmPublisher) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.session == nil {
		return nil
	}
	err := p.session.Close()
	p.session = nil
	return err
}

func (p *ConfirmPublisher) ensureSessionLocked(ctx context.Context) (Session, error) {
	if p.session != nil {
		select {
		case <-p.session.ChannelClosed():
			p.resetSessionLocked()
		case <-p.session.ConnectionClosed():
			p.resetSessionLocked()
		default:
			return p.session, nil
		}
	}
	dialCtx, cancel := context.WithTimeout(ctx, p.dialTimeout)
	defer cancel()
	sess, err := p.dial(dialCtx, p.dialTimeout)
	if err != nil {
		return nil, fmt.Errorf("connect RabbitMQ: %w", err)
	}
	if err := sess.DeclareTopology(p.topology); err != nil {
		_ = sess.Close()
		return nil, fmt.Errorf("declare RabbitMQ topology: %w", err)
	}
	p.session = sess
	return sess, nil
}

func (p *ConfirmPublisher) resetSessionLocked() {
	if p.session != nil {
		_ = p.session.Close()
		p.session = nil
	}
}

func (p *ConfirmPublisher) drainReturns(returns <-chan amqp.Return, matchID string) *amqp.Return {
	if returns == nil {
		return nil
	}
	var matched *amqp.Return
	for {
		select {
		case ret, ok := <-returns:
			if !ok {
				return matched
			}
			if matchID != "" && ret.MessageId == matchID {
				retCopy := ret
				matched = &retCopy
			} else {
				p.logger.Warn("discarded stale RabbitMQ basic.return",
					"returned_message_id", ret.MessageId,
					"reply_code", ret.ReplyCode,
				)
			}
		default:
			return matched
		}
	}
}

type amqpSession struct {
	conn       *amqp.Connection
	ch         *amqp.Channel
	returns    chan amqp.Return
	chClosed   chan *amqp.Error
	connClosed chan *amqp.Error
	closeOnce  sync.Once
}

func dialAMQPSession(ctx context.Context, brokerURL string, dialTimeout time.Duration) (Session, error) {
	dialer := &net.Dialer{Timeout: dialTimeout}
	conn, err := amqp.DialConfig(brokerURL, amqp.Config{
		Dial: func(network, addr string) (net.Conn, error) {
			return dialer.DialContext(ctx, network, addr)
		},
		Heartbeat: 10 * time.Second,
		Locale:    "en_US",
	})
	if err != nil {
		// Do not include brokerURL in the error message because it may hold credentials.
		return nil, errors.New("AMQP dial failed")
	}
	ch, err := conn.Channel()
	if err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("open AMQP channel: %w", err)
	}
	if err := ch.Confirm(false); err != nil {
		_ = ch.Close()
		_ = conn.Close()
		return nil, fmt.Errorf("enable AMQP publisher confirms: %w", err)
	}
	returns := ch.NotifyReturn(make(chan amqp.Return, 16))
	chClosed := ch.NotifyClose(make(chan *amqp.Error, 1))
	connClosed := conn.NotifyClose(make(chan *amqp.Error, 1))
	return &amqpSession{
		conn:       conn,
		ch:         ch,
		returns:    returns,
		chClosed:   chClosed,
		connClosed: connClosed,
	}, nil
}

func (s *amqpSession) DeclareTopology(topo Topology) error {
	if err := s.ch.ExchangeDeclare(topo.DLX, "direct", true, false, false, false, nil); err != nil {
		return fmt.Errorf("declare DLX %q: %w", topo.DLX, err)
	}
	if _, err := s.ch.QueueDeclare(topo.DLQ, true, false, false, false, nil); err != nil {
		return fmt.Errorf("declare DLQ %q: %w", topo.DLQ, err)
	}
	if err := s.ch.QueueBind(topo.DLQ, topo.DLQRoutingKey, topo.DLX, false, nil); err != nil {
		return fmt.Errorf("bind DLQ %q to %q: %w", topo.DLQ, topo.DLX, err)
	}
	if err := s.ch.ExchangeDeclare(topo.Exchange, "topic", true, false, false, false, nil); err != nil {
		return fmt.Errorf("declare exchange %q: %w", topo.Exchange, err)
	}
	args := amqp.Table{
		"x-dead-letter-exchange":    topo.DLX,
		"x-dead-letter-routing-key": topo.DLQRoutingKey,
	}
	if _, err := s.ch.QueueDeclare(topo.Queue, true, false, false, false, args); err != nil {
		return fmt.Errorf("declare queue %q: %w", topo.Queue, err)
	}
	if err := s.ch.QueueBind(topo.Queue, topo.BindingKey, topo.Exchange, false, nil); err != nil {
		return fmt.Errorf("bind queue %q to %q: %w", topo.Queue, topo.Exchange, err)
	}
	return nil
}

func (s *amqpSession) PublishConfirm(ctx context.Context, msg Message) (ConfirmHandle, error) {
	headers := amqp.Table{}
	for k, v := range msg.Headers {
		headers[k] = v
	}
	dc, err := s.ch.PublishWithDeferredConfirmWithContext(
		ctx,
		msg.Exchange,
		msg.RoutingKey,
		true,  // mandatory: detect unroutable messages via basic.return
		false, // immediate: deprecated in RabbitMQ
		amqp.Publishing{
			Headers:       headers,
			ContentType:   msg.ContentType,
			DeliveryMode:  amqp.Persistent,
			CorrelationId: msg.CorrelationID,
			MessageId:     msg.MessageID,
			Timestamp:     msg.Timestamp,
			Type:          msg.Type,
			Body:          msg.Body,
		},
	)
	if err != nil {
		return nil, err
	}
	return dc, nil
}

func (s *amqpSession) Returns() <-chan amqp.Return          { return s.returns }
func (s *amqpSession) ChannelClosed() <-chan *amqp.Error    { return s.chClosed }
func (s *amqpSession) ConnectionClosed() <-chan *amqp.Error { return s.connClosed }

func (s *amqpSession) Close() error {
	var closeErr error
	s.closeOnce.Do(func() {
		if s.ch != nil {
			if err := s.ch.Close(); err != nil && closeErr == nil {
				closeErr = err
			}
		}
		if s.conn != nil {
			if err := s.conn.Close(); err != nil && closeErr == nil {
				closeErr = err
			}
		}
	})
	return closeErr
}
