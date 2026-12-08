package kafka

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/Shopify/sarama"

	"github.com/msales/stats/metric"
)

const (
	statsConsumed  = "kafka.consumer.consumed"
	statsError     = "kafka.consumer.error"
	statsRebalance = "kafka.consumer.rebalance"
	statsLag       = "kafka.consumer.lag"

	defaultStatsInterval = 10 * time.Second
)

// sourceStats reports what a source does, tagged with its topic and consumer
// group: the messages consumed and the lag every interval, consumer errors and
// rebalances as they happen. Consuming a message only touches atomics of its
// claim. It is safe for concurrent use, and a nil *sourceStats, which a source
// with StatsDisabled holds, reports nothing.
type sourceStats struct {
	topic metric.Label
	group metric.Label

	// released holds the messages consumed by claims that ended since the
	// previous report.
	released atomic.Int64

	mu     sync.Mutex
	claims map[int32]*claimStats

	done chan struct{}
	wg   sync.WaitGroup
}

// claimStats is the position of a source in one claimed partition. A nil
// *claimStats, the claim of a nil *sourceStats, records nothing.
type claimStats struct {
	claim sarama.ConsumerGroupClaim

	consumed atomic.Int64
	// next is the offset of the next message to consume. It is negative until
	// the first message when the claim starts from the newest or oldest offset.
	next atomic.Int64
}

// newSourceStats starts reporting the stats of a source with the given
// configuration, or returns nil when they are disabled.
func newSourceStats(c *SourceConfig) *sourceStats {
	if c.StatsDisabled {
		return nil
	}

	interval := c.StatsInterval
	if interval <= 0 {
		interval = defaultStatsInterval
	}

	s := &sourceStats{
		topic:  metric.String("topic", c.Topic),
		group:  metric.String("group", c.GroupID),
		claims: make(map[int32]*claimStats),
		done:   make(chan struct{}),
	}

	s.wg.Add(1)
	go s.run(interval)

	return s
}

func (s *sourceStats) run(interval time.Duration) {
	defer s.wg.Done()

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			s.report()
		case <-s.done:
			s.report()
			return
		}
	}
}

// report sends the messages consumed since the previous report and the lag
// summed over the partitions the source holds.
func (s *sourceStats) report() {
	consumed := s.released.Swap(0)

	var lag int64

	s.mu.Lock()
	for _, claim := range s.claims {
		consumed += claim.consumed.Swap(0)
		lag += claim.lag()
	}
	s.mu.Unlock()

	metric.Inc(statsConsumed, consumed, s.topic, s.group)
	metric.Gauge(statsLag, float64(lag), s.topic, s.group)
}

// claim starts tracking a claimed partition. The caller records every message
// it takes from the claim on the result, and releases the claim when it ends.
func (s *sourceStats) claim(claim sarama.ConsumerGroupClaim) *claimStats {
	if s == nil {
		return nil
	}

	c := &claimStats{claim: claim}
	c.next.Store(claim.InitialOffset())

	s.mu.Lock()
	s.claims[claim.Partition()] = c
	s.mu.Unlock()

	return c
}

// release stops tracking a claim, keeping the messages it consumed since the
// previous report for the next one.
func (s *sourceStats) release(c *claimStats) {
	if s == nil {
		return
	}

	s.mu.Lock()
	if s.claims[c.claim.Partition()] == c {
		delete(s.claims, c.claim.Partition())
	}
	s.mu.Unlock()

	s.released.Add(c.consumed.Swap(0))
}

// rebalanced counts a consumer group session: the first one, and the one
// after every rebalance.
func (s *sourceStats) rebalanced() {
	if s == nil {
		return
	}

	metric.Inc(statsRebalance, 1, s.topic, s.group)
}

func (s *sourceStats) failed() {
	if s == nil {
		return
	}

	metric.Inc(statsError, 1, s.topic, s.group)
}

// close sends a last report and stops reporting.
func (s *sourceStats) close() {
	if s == nil {
		return
	}

	close(s.done)
	s.wg.Wait()
}

func (c *claimStats) consumedMessage(offset int64) {
	if c == nil {
		return
	}

	c.next.Store(offset + 1)
	c.consumed.Add(1)
}

func (c *claimStats) lag() int64 {
	next := c.next.Load()
	if next < 0 {
		return 0
	}

	return max(c.claim.HighWaterMarkOffset()-next, 0)
}
