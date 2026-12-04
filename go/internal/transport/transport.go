// Package transport has the MQTT and Kafka plumbing shared by the commands.
package transport

import (
	"context"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"log/slog"
	"net/url"
	"strings"
	"sync/atomic"
	"time"

	"github.com/eclipse/paho.golang/autopaho"
	"github.com/eclipse/paho.golang/paho"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	pb "github.com/mathew29042004/tarang/go/gen/telemetryv1"
	"github.com/mathew29042004/tarang/go/internal/wire"
)

// ---------------------------------------------------------------- MQTT

type mqttMsg struct {
	topic   string
	payload []byte
}

// MQTTPool publishes over a fixed number of MQTT connections. A gateway's
// topic always maps to the same connection, so its batches stay in order.
type MQTTPool struct {
	conns  []*autopaho.ConnectionManager
	queues []chan mqttMsg
	Errors atomic.Int64
	log    *slog.Logger
}

func NewMQTTPool(ctx context.Context, broker string, n int, clientPrefix string, log *slog.Logger) (*MQTTPool, error) {
	u, err := url.Parse(broker)
	if err != nil {
		return nil, err
	}
	p := &MQTTPool{log: log}
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("%s-%d", clientPrefix, i)
		cm, err := autopaho.NewConnection(ctx, autopaho.ClientConfig{
			ServerUrls:                    []*url.URL{u},
			KeepAlive:                     20,
			CleanStartOnInitialConnection: true,
			ConnectRetryDelay:             2 * time.Second,
			OnConnectError:                func(err error) { log.Warn("mqtt connect failed", "client", id, "err", err) },
			ClientConfig:                  paho.ClientConfig{ClientID: id},
		})
		if err != nil {
			return nil, err
		}
		q := make(chan mqttMsg, 4096)
		p.conns = append(p.conns, cm)
		p.queues = append(p.queues, q)
		go p.worker(ctx, cm, q)
	}
	for _, cm := range p.conns {
		if err := cm.AwaitConnection(ctx); err != nil {
			return nil, err
		}
	}
	return p, nil
}

func (p *MQTTPool) worker(ctx context.Context, cm *autopaho.ConnectionManager, q chan mqttMsg) {
	for m := range q {
		for attempt := 0; ; attempt++ {
			pctx, cancel := context.WithTimeout(ctx, 10*time.Second)
			_, err := cm.Publish(pctx, &paho.Publish{QoS: 1, Topic: m.topic, Payload: m.payload})
			cancel()
			if err == nil {
				break
			}
			if ctx.Err() != nil {
				return
			}
			p.Errors.Add(1)
			if attempt%10 == 0 {
				p.log.Warn("mqtt publish failed, retrying", "topic", m.topic, "err", err)
			}
			time.Sleep(500 * time.Millisecond)
		}
	}
}

// PublishBatch marshals synchronously and queues the bytes. It blocks when
// the connection's queue is full, which slows the simulator down instead of
// dropping data (backpressure).
func (p *MQTTPool) PublishBatch(topic string, b *pb.TelemetryBatch) error {
	data, err := proto.Marshal(b)
	if err != nil {
		return err
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(topic))
	p.queues[int(h.Sum32())%len(p.queues)] <- mqttMsg{topic, data}
	return nil
}

func (p *MQTTPool) QueueDepth() int {
	n := 0
	for _, q := range p.queues {
		n += len(q)
	}
	return n
}

// ---------------------------------------------------------------- Kafka

func NewKafka(brokers string, opts ...kgo.Opt) (*kgo.Client, error) {
	base := []kgo.Opt{
		kgo.SeedBrokers(strings.Split(brokers, ",")...),
		kgo.ProducerBatchCompression(kgo.ZstdCompression()),
		kgo.ProducerLinger(5 * time.Millisecond),
		kgo.ProducerBatchMaxBytes(1 << 20),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.MaxBufferedRecords(200_000),
	}
	return kgo.NewClient(append(base, opts...)...)
}

// Topic layout. Partition counts are for the laptop; the cloud values file
// raises them.
type TopicSpec struct {
	Name       string
	Partitions int32
	Configs    map[string]*string
}

func str(s string) *string { return &s }

func Topics(partitions int32) []TopicSpec {
	week := str("604800000")
	// Outputs of Flink get the broker's append time as their timestamp, so
	// "when did it reach Kafka" is measurable downstream (Flink would
	// otherwise stamp records with their event time).
	appended := func(m map[string]*string) map[string]*string {
		m["message.timestamp.type"] = str("LogAppendTime")
		return m
	}
	return []TopicSpec{
		{wire.TopicTelemetry, partitions, map[string]*string{"retention.ms": week, "compression.type": str("producer")}},
		{wire.TopicPhasor, max(2, partitions/4), map[string]*string{"retention.ms": str("86400000")}},
		{wire.TopicDLQ, 1, map[string]*string{"retention.ms": week}},
		{wire.TopicReference, 1, map[string]*string{"cleanup.policy": str("compact")}},
		{wire.TopicLabels, 1, map[string]*string{"retention.ms": str("2592000000")}},
		{wire.TopicEvents, 3, appended(map[string]*string{"retention.ms": str("2592000000")})},
		{"agg.transformer_1m.v1", partitions / 2, appended(map[string]*string{"retention.ms": week})},
		{"agg.phasor_1s.v1", 2, appended(map[string]*string{"retention.ms": str("86400000")})},
		{"ev.sessions.v1", 2, appended(map[string]*string{"retention.ms": str("2592000000")})},
		{wire.TopicControl, 1, appended(map[string]*string{"retention.ms": week})},
		{"telemetry.late.v1", 1, appended(map[string]*string{"retention.ms": week})},
	}
}

// CommunityTopics are the public-charger check-in topics. The API creates them, so the charger
// finder works whether or not the simulator side has started.
func CommunityTopics() []TopicSpec {
	appended := func(m map[string]*string) map[string]*string {
		m["message.timestamp.type"] = str("LogAppendTime")
		return m
	}
	return []TopicSpec{
		{wire.TopicCheckins, 3, map[string]*string{"retention.ms": str("31536000000")}}, // a year: the replayable source of truth
		{wire.TopicStationStatus, 3, appended(map[string]*string{"cleanup.policy": str("compact")})},
		{wire.TopicCommunityAlert, 1, appended(map[string]*string{"retention.ms": str("7776000000")})},
		{wire.TopicRejected, 1, appended(map[string]*string{"retention.ms": str("2592000000")})},
	}
}

// EnsureTopics creates any missing topics. Existing ones are left alone.
func EnsureTopics(ctx context.Context, cl *kgo.Client, specs []TopicSpec, rf int16, log *slog.Logger) error {
	adm := kadm.NewClient(cl)
	existing, err := adm.ListTopics(ctx)
	if err != nil {
		return err
	}
	for _, s := range specs {
		if existing.Has(s.Name) {
			log.Info("topic exists", "topic", s.Name)
			continue
		}
		res, err := adm.CreateTopic(ctx, s.Partitions, rf, s.Configs, s.Name)
		if err != nil {
			return err
		}
		if res.Err != nil {
			return fmt.Errorf("create %s: %w", s.Name, res.Err)
		}
		log.Info("topic created", "topic", s.Name, "partitions", s.Partitions)
	}
	return nil
}

// KafkaDirect publishes readings straight to Kafka, skipping MQTT and the
// bridge. Used by the throughput benchmark.
type KafkaDirect struct {
	cl       *kgo.Client
	Produced atomic.Int64
	Errors   atomic.Int64
}

func NewKafkaDirect(cl *kgo.Client) *KafkaDirect { return &KafkaDirect{cl: cl} }

func (k *KafkaDirect) PublishBatch(_ string, b *pb.TelemetryBatch) error {
	now := time.Now()
	for _, t := range b.Items {
		if wire.Validate(t, now) != nil {
			k.Errors.Add(1)
			continue
		}
		v, err := proto.Marshal(t)
		if err != nil {
			return err
		}
		k.cl.Produce(context.Background(), &kgo.Record{Topic: wire.TopicFor(t), Key: []byte(t.DeviceId), Value: v},
			func(_ *kgo.Record, err error) {
				if err != nil {
					k.Errors.Add(1)
				} else {
					k.Produced.Add(1)
				}
			})
	}
	return nil
}

// JSONSink writes JSON values to one topic, keyed by key(v).
type JSONSink[T any] struct {
	Cl    *kgo.Client
	Topic string
	Key   func(T) string
	Log   *slog.Logger
}

func (s JSONSink[T]) Send(v T) {
	data, _ := json.Marshal(v)
	s.Cl.Produce(context.Background(), &kgo.Record{Topic: s.Topic, Key: []byte(s.Key(v)), Value: data},
		func(_ *kgo.Record, err error) {
			if err != nil && s.Log != nil {
				s.Log.Warn("kafka produce failed", "topic", s.Topic, "err", err)
			}
		})
}
