// tarang-sim runs the simulated device fleet.
//
//	tarang-sim -devices 5000 -mqtt mqtt://mosquitto:1883 -kafka kafka:9092
//	tarang-sim -devices 100000 -direct-kafka   # throughput benchmark, no MQTT
//
// It publishes the network topology to the compacted reference topic, the
// readings over MQTT (or straight to Kafka), and one label per injected fault.
// POST /inject?fault=NAME on the HTTP port triggers a specific fault.
package main

import (
	"context"
	"encoding/json"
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

	"github.com/mathew29042004/tarang/go/internal/metrics"
	"github.com/mathew29042004/tarang/go/internal/sim"
	"github.com/mathew29042004/tarang/go/internal/topology"
	"github.com/mathew29042004/tarang/go/internal/transport"
	"github.com/mathew29042004/tarang/go/internal/wire"
)

func main() {
	var (
		devices      = flag.Int("devices", 5000, "meters + inverters + chargers (PMUs come on top)")
		seed         = flag.Uint64("seed", 42, "topology seed")
		mqttURL      = flag.String("mqtt", "mqtt://localhost:1883", "MQTT broker")
		mqttConns    = flag.Int("mqtt-conns", 16, "MQTT connections shared by the gateways")
		brokers      = flag.String("kafka", "localhost:9092", "Kafka bootstrap servers")
		direct       = flag.Bool("direct-kafka", false, "skip MQTT and write readings straight to Kafka (benchmark)")
		meterEvery   = flag.Duration("meter-interval", 5*time.Second, "meter reporting interval")
		invEvery     = flag.Duration("inverter-interval", 5*time.Second, "inverter reporting interval")
		pmuHz        = flag.Int("pmu-hz", 10, "PMU samples per second per substation")
		flushEvery   = flag.Duration("flush", time.Second, "gateway upload interval")
		faultEvery   = flag.Duration("fault-every", 45*time.Second, "mean time between injected faults (0 = none)")
		tamperWindow = flag.Duration("tamper-window", 5*time.Minute, "must match TAMPER_WINDOW in the Flink job")
		todOffset    = flag.Duration("tod-offset", 0, "shift the time of day used by load and solar profiles (e.g. 6h)")
		httpAddr     = flag.String("http", ":9101", "metrics and fault-trigger endpoint")
		topoOut      = flag.String("topology-out", "", "also write the topology as JSON to this file")
	)
	flag.Parse()
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	net := topology.Generate(*devices, *seed)
	log.Info("topology generated", "substations", len(net.Substations), "feeders", len(net.Feeders),
		"transformers", len(net.Transformers), "devices", len(net.Devices))
	if *topoOut != "" {
		data, _ := json.MarshalIndent(net, "", " ")
		if err := os.WriteFile(*topoOut, data, 0o644); err != nil {
			log.Error("write topology", "err", err)
		}
	}

	kc, err := transport.NewKafka(*brokers, kgo.ProducerLinger(20*time.Millisecond))
	if err != nil {
		fail(log, "kafka", err)
	}
	defer kc.Close()
	waitKafka(ctx, kc, log)
	publishReference(ctx, kc, net, log)

	labels := transport.JSONSink[sim.Label]{Cl: kc, Topic: wire.TopicLabels, Key: func(l sim.Label) string { return l.EntityID }, Log: log}
	reg := metrics.NewRegistry()

	var pub sim.Publisher
	if *direct {
		kd := transport.NewKafkaDirect(kc)
		pub = kd
		reg.Gauge("tarang_sim_kafka_produced_total", "readings acknowledged by Kafka", func() float64 { return float64(kd.Produced.Load()) })
		reg.Gauge("tarang_sim_kafka_errors_total", "readings rejected", func() float64 { return float64(kd.Errors.Load()) })
	} else {
		mp, err := transport.NewMQTTPool(ctx, *mqttURL, *mqttConns, "tarang-sim", log)
		if err != nil {
			fail(log, "mqtt", err)
		}
		pub = mp
		reg.Gauge("tarang_sim_mqtt_queue_depth", "batches waiting for an MQTT connection", func() float64 { return float64(mp.QueueDepth()) })
		reg.Gauge("tarang_sim_mqtt_errors_total", "failed MQTT publishes (retried)", func() float64 { return float64(mp.Errors.Load()) })
	}

	eng := sim.New(sim.Config{
		Net: net, MeterInterval: *meterEvery, InverterInterval: *invEvery, PMUHz: *pmuHz,
		FlushInterval: *flushEvery, TODOffset: *todOffset, FaultEvery: *faultEvery,
		TamperWindow: *tamperWindow, Seed: *seed,
	}, pub, labelFunc(labels.Send), log)

	if !*direct {
		go subscribeControl(ctx, *mqttURL, eng, log)
	}

	reg.Gauge("tarang_sim_readings_total", "readings handed to the publisher", func() float64 { return float64(eng.Stats.Readings.Load()) })
	reg.Gauge("tarang_sim_batches_total", "gateway batches published", func() float64 { return float64(eng.Stats.Batches.Load()) })
	reg.Gauge("tarang_sim_faults_total", "faults injected", func() float64 { return float64(eng.Stats.Faults.Load()) })
	reg.Gauge("tarang_sim_devices", "simulated devices", func() float64 { return float64(len(net.Devices)) })

	mux := http.NewServeMux()
	mux.Handle("/metrics", reg)
	mux.HandleFunc("POST /inject", func(w http.ResponseWriter, r *http.Request) {
		f := r.URL.Query().Get("fault")
		if !eng.Trigger(f) {
			http.Error(w, "trigger queue full", http.StatusServiceUnavailable)
			return
		}
		fmt.Fprintf(w, "queued %s\n", f)
	})
	go func() { _ = http.ListenAndServe(*httpAddr, mux) }()

	go func() {
		t := time.NewTicker(10 * time.Second)
		defer t.Stop()
		var last int64
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				n := eng.Stats.Readings.Load()
				log.Info("progress", "readings_per_s", (n-last)/10, "total", n, "faults", eng.Stats.Faults.Load())
				last = n
			}
		}
	}()

	log.Info("simulator running", "direct_kafka", *direct, "meter_interval", meterEvery.String())
	if err := eng.Run(ctx); err != nil {
		fail(log, "run", err)
	}
	_ = kc.Flush(context.Background())
}

// subscribeControl is the charge-point backend's side of smart charging: it receives caps for
// the chargers behind a transformer and applies them (in OCPP: SetChargingProfile).
func subscribeControl(ctx context.Context, broker string, eng *sim.Engine, log *slog.Logger) {
	u, err := url.Parse(broker)
	if err != nil {
		return
	}
	_, err = autopaho.NewConnection(ctx, autopaho.ClientConfig{
		ServerUrls: []*url.URL{u}, KeepAlive: 20, CleanStartOnInitialConnection: true,
		ConnectRetryDelay: 2 * time.Second,
		OnConnectionUp: func(cm *autopaho.ConnectionManager, _ *paho.Connack) {
			_, _ = cm.Subscribe(ctx, &paho.Subscribe{Subscriptions: []paho.SubscribeOptions{{Topic: wire.ControlMQTTPrefix + "#", QoS: 1}}})
		},
		ClientConfig: paho.ClientConfig{
			ClientID: "tarang-sim-cpms",
			OnPublishReceived: []func(paho.PublishReceived) (bool, error){func(pr paho.PublishReceived) (bool, error) {
				var c sim.ChargingLimit
				if err := json.Unmarshal(pr.Packet.Payload, &c); err != nil {
					log.Warn("bad control message", "err", err)
					return true, nil
				}
				eng.ApplyLimit(c)
				return true, nil
			}},
		},
	})
	if err != nil {
		log.Error("control subscribe", "err", err)
	}
}

type labelFunc func(sim.Label)

func (f labelFunc) Label(l sim.Label) { f(l) }

// referenceRecord is one asset in the compacted reference topic. Flink holds
// all of them in broadcast state.
type referenceRecord struct {
	EntityType  string                `json:"entity_type"`
	ID          string                `json:"id"`
	Device      *topology.Device      `json:"device,omitempty"`
	Substation  *topology.Substation  `json:"substation,omitempty"`
	Transformer *topology.Transformer `json:"transformer,omitempty"`
}

func publishReference(ctx context.Context, kc *kgo.Client, net *topology.Network, log *slog.Logger) {
	var recs []*kgo.Record
	add := func(id string, v any) {
		data, _ := json.Marshal(v)
		recs = append(recs, &kgo.Record{Topic: wire.TopicReference, Key: []byte(id), Value: data})
	}
	for i := range net.Substations {
		s := net.Substations[i]
		add(s.ID, referenceRecord{EntityType: "substation", ID: s.ID, Substation: &s})
	}
	for i := range net.Transformers {
		t := net.Transformers[i]
		add(t.ID, referenceRecord{EntityType: "transformer", ID: t.ID, Transformer: &t})
	}
	for i := range net.Devices {
		d := net.Devices[i]
		add(d.ID, referenceRecord{EntityType: "device", ID: d.ID, Device: &d})
	}
	if err := kc.ProduceSync(ctx, recs...).FirstErr(); err != nil {
		fail(log, "publish reference", err)
	}
	log.Info("reference data published", "records", len(recs))
}

func waitKafka(ctx context.Context, kc *kgo.Client, log *slog.Logger) {
	for {
		if err := kc.Ping(ctx); err == nil {
			return
		} else if ctx.Err() != nil {
			os.Exit(1)
		} else {
			log.Info("waiting for kafka", "err", err)
		}
		time.Sleep(2 * time.Second)
	}
}

func fail(log *slog.Logger, what string, err error) {
	log.Error(what, "err", err)
	os.Exit(1)
}
