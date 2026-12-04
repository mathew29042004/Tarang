// tarang-bridge moves gateway batches from MQTT into Kafka.
//
// Delivery is at-least-once end to end: a batch is acknowledged to the MQTT
// broker only after Kafka has acknowledged every record in it, so a bridge
// crash makes the broker redeliver. Duplicates that this creates are removed
// in Flink by (device_id, seq).
//
// Several bridge connections (and several bridge processes) share the work
// through an MQTT 5 shared subscription.
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/eclipse/paho.golang/autopaho"
	"github.com/eclipse/paho.golang/paho"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	pb "github.com/mathew29042004/tarang/go/gen/telemetryv1"
	"github.com/mathew29042004/tarang/go/internal/metrics"
	"github.com/mathew29042004/tarang/go/internal/transport"
	"github.com/mathew29042004/tarang/go/internal/wire"
)

func main() {
	var (
		mqttURL    = flag.String("mqtt", "mqtt://localhost:1883", "MQTT broker")
		brokers    = flag.String("kafka", "localhost:9092", "Kafka bootstrap servers")
		conns      = flag.Int("conns", 4, "MQTT connections in the shared subscription")
		group      = flag.String("group", "bridge", "shared subscription group")
		filter     = flag.String("topic", "tarang/v1/#", "MQTT topic filter")
		httpAddr   = flag.String("http", ":9102", "metrics endpoint")
		partitions = flag.Int("partitions", 12, "partitions for telemetry.raw.v1 when creating topics")
		rf         = flag.Int("replication", 1, "replication factor when creating topics")
		// Client ids must be stable across restarts. With MQTT persistent sessions and
		// shared subscriptions, a restart under new ids leaves the old sessions in the
		// share group, and the broker keeps routing a share of the traffic to sessions
		// nobody reads. (Found the hard way: see docs/INCIDENTS.md.)
		prefix    = flag.String("client-prefix", "tarang-bridge", "MQTT client id prefix; ids are <prefix>-<n>")
		expiry    = flag.Uint("session-expiry", 3600, "MQTT session expiry in seconds (0 = end the session on disconnect)")
		exitAfter = flag.Duration("exit-after", 0, "stop after this long (used to drain orphaned sessions)")
	)
	flag.Parse()
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	kc, err := transport.NewKafka(*brokers, kgo.ProducerLinger(5*time.Millisecond))
	if err != nil {
		log.Error("kafka", "err", err)
		os.Exit(1)
	}
	defer kc.Close()
	for kc.Ping(ctx) != nil {
		log.Info("waiting for kafka")
		time.Sleep(2 * time.Second)
	}
	if err := transport.EnsureTopics(ctx, kc, transport.Topics(int32(*partitions)), int16(*rf), log); err != nil {
		log.Error("topics", "err", err)
		os.Exit(1)
	}

	reg := metrics.NewRegistry()
	m := &bridgeMetrics{
		batches:   reg.Counter("tarang_bridge_batches_total", "MQTT batches received"),
		accepted:  reg.Counter("tarang_bridge_readings_total", "readings written to Kafka"),
		rejected:  reg.Counter("tarang_bridge_rejected_total", "readings sent to the DLQ"),
		badBatch:  reg.Counter("tarang_bridge_bad_batches_total", "payloads that were not a TelemetryBatch"),
		kafkaErrs: reg.Counter("tarang_bridge_kafka_errors_total", "failed Kafka writes (batch not acked, MQTT redelivers)"),
		buffered:  reg.Histogram("tarang_bridge_buffer_age_seconds", "event time to gateway send (time spent buffered)", metrics.LatencyBuckets),
		transit:   reg.Histogram("tarang_bridge_transit_seconds", "gateway send to Kafka ack", metrics.LatencyBuckets),
		e2e:       reg.Histogram("tarang_bridge_event_to_kafka_seconds", "event time to Kafka ack", metrics.LatencyBuckets),
	}
	go func() {
		mux := http.NewServeMux()
		mux.Handle("/metrics", reg)
		_ = http.ListenAndServe(*httpAddr, mux)
	}()

	u, err := url.Parse(*mqttURL)
	if err != nil {
		log.Error("mqtt url", "err", err)
		os.Exit(1)
	}
	shared := fmt.Sprintf("$share/%s/%s", *group, *filter)
	if *exitAfter > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, *exitAfter)
		defer cancel()
	}
	for i := 0; i < *conns; i++ {
		id := fmt.Sprintf("%s-%d", *prefix, i)
		handler := func(pr paho.PublishReceived) (bool, error) {
			p := pr.Packet
			if err := m.handle(ctx, kc, p, log); err != nil {
				// Not acknowledged: the broker keeps the message for this
				// session and redelivers it after reconnect.
				log.Warn("batch not acknowledged", "topic", p.Topic, "err", err)
				return true, nil
			}
			if err := pr.Client.Ack(p); err != nil {
				log.Warn("mqtt ack failed", "err", err)
			}
			return true, nil
		}
		_, err = autopaho.NewConnection(ctx, autopaho.ClientConfig{
			ServerUrls: []*url.URL{u},
			KeepAlive:  20,
			// Persistent session so unacknowledged QoS 1 messages survive a
			// bridge restart.
			CleanStartOnInitialConnection: false,
			SessionExpiryInterval:         uint32(*expiry),
			ConnectRetryDelay:             2 * time.Second,
			OnConnectionUp: func(cm *autopaho.ConnectionManager, _ *paho.Connack) {
				if _, err := cm.Subscribe(ctx, &paho.Subscribe{Subscriptions: []paho.SubscribeOptions{{Topic: shared, QoS: 1}}}); err != nil {
					log.Error("subscribe", "err", err)
				} else {
					log.Info("subscribed", "client", id, "filter", shared)
				}
			},
			OnConnectError: func(err error) { log.Warn("mqtt connect", "client", id, "err", err) },
			ClientConfig: paho.ClientConfig{
				ClientID:                   id,
				EnableManualAcknowledgment: true,
				OnPublishReceived:          []func(paho.PublishReceived) (bool, error){handler},
			},
		})
		if err != nil {
			log.Error("mqtt", "err", err)
			os.Exit(1)
		}
	}
	go forwardControl(ctx, *brokers, u, *prefix+"-ctl", log, reg.Counter("tarang_bridge_control_total", "smart-charging commands forwarded to MQTT"))
	log.Info("bridge running", "conns", *conns)
	<-ctx.Done()
}

// forwardControl carries smart-charging commands the other way: from Flink's Kafka topic to
// the charge-point backends over MQTT (tarang/ctl/v1/<transformer>). Commands are idempotent
// (a cap with an expiry), so at-least-once is enough; a consumer group remembers progress.
func forwardControl(ctx context.Context, brokers string, u *url.URL, clientID string, log *slog.Logger, sent *metrics.Counter) {
	cm, err := autopaho.NewConnection(ctx, autopaho.ClientConfig{
		ServerUrls: []*url.URL{u}, KeepAlive: 20, CleanStartOnInitialConnection: true,
		ConnectRetryDelay: 2 * time.Second,
		OnConnectError:    func(err error) { log.Warn("control mqtt connect", "err", err) },
		ClientConfig:      paho.ClientConfig{ClientID: clientID},
	})
	if err != nil {
		log.Error("control mqtt", "err", err)
		return
	}
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers), kgo.ConsumerGroup("bridge-control"),
		kgo.ConsumeTopics(wire.TopicControl), kgo.ConsumeResetOffset(kgo.NewOffset().AtEnd()))
	if err != nil {
		log.Error("control kafka", "err", err)
		return
	}
	defer cl.Close()
	for ctx.Err() == nil {
		fetches := cl.PollFetches(ctx)
		fetches.EachRecord(func(r *kgo.Record) {
			for {
				pctx, cancel := context.WithTimeout(ctx, 10*time.Second)
				_, err := cm.Publish(pctx, &paho.Publish{QoS: 1, Topic: wire.ControlMQTTPrefix + string(r.Key), Payload: r.Value})
				cancel()
				if err == nil || ctx.Err() != nil {
					break
				}
				log.Warn("control publish failed, retrying", "err", err)
				time.Sleep(time.Second)
			}
			sent.Inc()
		})
		_ = cl.CommitUncommittedOffsets(ctx)
	}
}

type bridgeMetrics struct {
	batches, accepted, rejected, badBatch, kafkaErrs *metrics.Counter
	buffered, transit, e2e                           *metrics.Histogram
}

func (m *bridgeMetrics) handle(ctx context.Context, kc *kgo.Client, p *paho.Publish, log *slog.Logger) error {
	m.batches.Inc()
	var b pb.TelemetryBatch
	if err := proto.Unmarshal(p.Payload, &b); err != nil {
		m.badBatch.Inc()
		rec := &kgo.Record{Topic: wire.TopicDLQ, Key: []byte(p.Topic), Value: p.Payload,
			Headers: []kgo.RecordHeader{{Key: "error", Value: []byte("not a TelemetryBatch: " + err.Error())}, {Key: "mqtt_topic", Value: []byte(p.Topic)}}}
		return kc.ProduceSync(ctx, rec).FirstErr()
	}
	now := time.Now()
	recs := make([]*kgo.Record, 0, len(b.Items))
	var rejected int64
	for _, t := range b.Items {
		v, _ := proto.Marshal(t)
		gw := []kgo.RecordHeader{{Key: "gateway", Value: []byte(b.GatewayId)}}
		if err := wire.Validate(t, now); err != nil {
			rejected++
			recs = append(recs, &kgo.Record{Topic: wire.TopicDLQ, Key: []byte(t.DeviceId), Value: v,
				Headers: append(gw, kgo.RecordHeader{Key: "error", Value: []byte(err.Error())})})
			continue
		}
		recs = append(recs, &kgo.Record{Topic: wire.TopicFor(t), Key: []byte(t.DeviceId), Value: v, Headers: gw})
	}
	if err := kc.ProduceSync(ctx, recs...).FirstErr(); err != nil {
		m.kafkaErrs.Inc()
		return err
	}
	ack := time.Now()
	m.accepted.Add(int64(len(recs)) - rejected)
	m.rejected.Add(rejected)
	for _, t := range b.Items {
		if t.SentTimeMs > 0 {
			m.buffered.Observe(float64(t.SentTimeMs-t.EventTimeMs) / 1000)
			m.transit.Observe(float64(ack.UnixMilli()-t.SentTimeMs) / 1000)
		}
		m.e2e.Observe(float64(ack.UnixMilli()-t.EventTimeMs) / 1000)
	}
	return nil
}
