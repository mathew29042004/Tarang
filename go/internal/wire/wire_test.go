package wire

import (
	"errors"
	"testing"
	"time"

	pb "github.com/mathew29042004/tarang/go/gen/telemetryv1"
)

func meter() *pb.Telemetry {
	return &pb.Telemetry{DeviceId: "MT-1", Kind: pb.DeviceKind_DEVICE_KIND_METER, Seq: 1,
		EventTimeMs: time.Now().UnixMilli(), SubstationId: "SS-1", TransformerId: "DT-1",
		Payload: &pb.Telemetry_Meter{Meter: &pb.MeterReading{ActivePowerKw: 1}}}
}

func TestValidate(t *testing.T) {
	now := time.Now()
	if err := Validate(meter(), now); err != nil {
		t.Fatalf("valid reading rejected: %v", err)
	}
	cases := map[string]struct {
		mut  func(*pb.Telemetry)
		want error
	}{
		"no device":       {func(x *pb.Telemetry) { x.DeviceId = "" }, ErrNoDevice},
		"no seq":          {func(x *pb.Telemetry) { x.Seq = 0 }, ErrNoSeq},
		"no substation":   {func(x *pb.Telemetry) { x.SubstationId = "" }, ErrNoTopology},
		"wrong payload":   {func(x *pb.Telemetry) { x.Kind = pb.DeviceKind_DEVICE_KIND_PMU }, ErrNoPayload},
		"unknown kind":    {func(x *pb.Telemetry) { x.Kind = 99 }, ErrNoKind},
		"clock in future": {func(x *pb.Telemetry) { x.EventTimeMs = now.Add(10 * time.Minute).UnixMilli() }, ErrFuture},
		"too old":         {func(x *pb.Telemetry) { x.EventTimeMs = now.Add(-8 * 24 * time.Hour).UnixMilli() }, ErrTooOld},
	}
	for name, c := range cases {
		m := meter()
		c.mut(m)
		if err := Validate(m, now); !errors.Is(err, c.want) {
			t.Errorf("%s: got %v, want %v", name, err, c.want)
		}
	}
}

func TestPMUGoesToItsOwnTopic(t *testing.T) {
	p := &pb.Telemetry{Kind: pb.DeviceKind_DEVICE_KIND_PMU}
	if TopicFor(p) != TopicPhasor || TopicFor(meter()) != TopicTelemetry {
		t.Fatal("routing")
	}
}
