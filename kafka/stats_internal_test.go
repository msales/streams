package kafka

import (
	"context"
	"testing"
	"time"

	"github.com/Shopify/sarama"
	"github.com/stretchr/testify/assert"

	"github.com/msales/stats/metric"
	"github.com/msales/stats/metric/metrictest"
)

func TestSourceStats_Report(t *testing.T) {
	tests := []struct {
		name string
		run  func(s *sourceStats)

		wantConsumed float64
		wantLag      float64
	}{
		{
			name: "one claim",
			run: func(s *sourceStats) {
				position := s.claim(&positionClaim{partition: 0, initialOffset: 120, highWaterMark: 180})
				position.consumedMessage(120)
				position.consumedMessage(121)
			},
			wantConsumed: 2,
			wantLag:      58,
		},
		{
			name: "lag summed over claims",
			run: func(s *sourceStats) {
				s.claim(&positionClaim{partition: 0, initialOffset: 120, highWaterMark: 180}).consumedMessage(149)
				s.claim(&positionClaim{partition: 3, initialOffset: 4000, highWaterMark: 4025}).consumedMessage(4009)
			},
			wantConsumed: 2,
			wantLag:      30 + 15,
		},
		{
			name: "claim starting from the newest offset",
			run: func(s *sourceStats) {
				s.claim(&positionClaim{partition: 0, initialOffset: sarama.OffsetNewest, highWaterMark: 180})
			},
			wantConsumed: 0,
			wantLag:      0,
		},
		{
			name: "claim caught up",
			run: func(s *sourceStats) {
				s.claim(&positionClaim{partition: 0, initialOffset: 120, highWaterMark: 180}).consumedMessage(179)
			},
			wantConsumed: 1,
			wantLag:      0,
		},
		{
			name: "released claim",
			run: func(s *sourceStats) {
				position := s.claim(&positionClaim{partition: 0, initialOffset: 120, highWaterMark: 180})
				position.consumedMessage(120)
				position.consumedMessage(121)
				position.consumedMessage(122)
				s.release(position)
			},
			wantConsumed: 3,
			wantLag:      0,
		},
		{
			name: "partition claimed again after a rebalance",
			run: func(s *sourceStats) {
				previous := s.claim(&positionClaim{partition: 0, initialOffset: 120, highWaterMark: 180})
				previous.consumedMessage(120)
				current := s.claim(&positionClaim{partition: 0, initialOffset: 121, highWaterMark: 180})
				s.release(previous)
				current.consumedMessage(121)
			},
			wantConsumed: 2,
			wantLag:      58,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			recorder := metrictest.New(t)
			s := newSourceStats(&SourceConfig{Topic: "clicks", GroupID: "stats", StatsInterval: time.Hour})
			t.Cleanup(s.close)

			tt.run(s)
			s.report()

			assert.Equal(t, tt.wantConsumed, recorder.Counter("kafka.consumer.consumed", metric.String("topic", "clicks"), metric.String("group", "stats")))
			assert.Equal(t, tt.wantLag, recorder.Gauge("kafka.consumer.lag", metric.String("topic", "clicks"), metric.String("group", "stats")))
		})
	}
}

func TestSourceStats_Events(t *testing.T) {
	recorder := metrictest.New(t)
	s := newSourceStats(&SourceConfig{Topic: "clicks", GroupID: "stats", StatsInterval: time.Hour})
	t.Cleanup(s.close)

	s.rebalanced()
	s.rebalanced()
	s.failed()

	assert.Equal(t, float64(2), recorder.Counter("kafka.consumer.rebalance", metric.String("topic", "clicks"), metric.String("group", "stats")))
	assert.Equal(t, float64(1), recorder.Counter("kafka.consumer.error", metric.String("topic", "clicks"), metric.String("group", "stats")))
}

func TestSourceStats_Disabled(t *testing.T) {
	recorder := metrictest.New(t)
	s := newSourceStats(&SourceConfig{Topic: "clicks", GroupID: "stats", StatsDisabled: true})

	assert.NotPanics(t, func() {
		position := s.claim(&positionClaim{partition: 0, initialOffset: 120, highWaterMark: 180})
		position.consumedMessage(120)
		s.release(position)
		s.rebalanced()
		s.failed()
		s.close()
	})
	assert.Empty(t, recorder.Metrics())
}

func TestConsumerHandler_ConsumeClaimStats(t *testing.T) {
	recorder := metrictest.New(t)
	handler := newConsumerHandler(make(chan *sarama.ConsumerMessage, 10), make(chan struct{}), newConsumptionTracker())
	handler.stats = newSourceStats(&SourceConfig{Topic: "clicks", GroupID: "stats", StatsInterval: time.Hour})
	claim := &positionClaim{partition: 2, initialOffset: 120, highWaterMark: 180, messages: make(chan *sarama.ConsumerMessage, 3)}
	claim.messages <- &sarama.ConsumerMessage{Topic: "clicks", Partition: 2, Offset: 120}
	claim.messages <- &sarama.ConsumerMessage{Topic: "clicks", Partition: 2, Offset: 121}
	close(claim.messages)

	assert.NoError(t, handler.ConsumeClaim(&contextSession{ctx: context.Background()}, claim))
	handler.stats.close()

	assert.Equal(t, float64(2), recorder.Counter("kafka.consumer.consumed", metric.String("topic", "clicks"), metric.String("group", "stats")))
}

// positionClaim is a claim of a partition at a given position.
type positionClaim struct {
	partition     int32
	initialOffset int64
	highWaterMark int64
	messages      chan *sarama.ConsumerMessage
}

func (c *positionClaim) Topic() string                            { return "clicks" }
func (c *positionClaim) Partition() int32                         { return c.partition }
func (c *positionClaim) InitialOffset() int64                     { return c.initialOffset }
func (c *positionClaim) HighWaterMarkOffset() int64               { return c.highWaterMark }
func (c *positionClaim) Messages() <-chan *sarama.ConsumerMessage { return c.messages }

// contextSession is a consumer group session that only has a context.
type contextSession struct {
	sarama.ConsumerGroupSession

	ctx context.Context
}

func (s *contextSession) Context() context.Context { return s.ctx }
