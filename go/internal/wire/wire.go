// Package wire holds the topic names and the validation rules shared by the
// MQTT bridge and the simulator's direct-to-Kafka benchmark mode.
package wire

import (
	"errors"
	"fmt"
	"time"

	pb "github.com/mathew29042004/tarang/go/gen/telemetryv1"
)

const (
	TopicTelemetry = "telemetry.raw.v1"           // meters, inverters, chargers; key = device_id
	TopicPhasor    = "grid.phasor.v1"             // PMU samples; separate topic so Flink can use a tight watermark
	TopicDLQ       = "telemetry.dlq.v1"           // payloads the bridge could not accept
	TopicReference = "reference.assets.v1"        // compacted; key = entity id
	TopicLabels    = "sim.labels.v1"              // ground truth for injected faults
	TopicEvents    = "grid.events.v1"             // written by Flink
	TopicControl   = "control.charging_limits.v1" // smart-charging commands from Flink; key = transformer

	// Public-charger community pipeline (real stations, real drivers).
	TopicCheckins       = "community.checkins.v1"       // driver check-ins from the API; key = station_id
	TopicStationStatus  = "community.station_status.v1" // per-station health from Flink; compacted, key = station_id
	TopicCommunityAlert = "community.alerts.v1"         // charger down / recovered, from Flink
	TopicRejected       = "community.rejected.v1"       // check-ins the trust filter dropped, with the reason

	// MQTT topic prefix for commands to charge-point backends. Deliberately outside
	// tarang/v1/#, which the bridge consumes as telemetry.
	ControlMQTTPrefix = "tarang/ctl/v1/"
)

// MaxFuture is how far ahead of the bridge's clock a reading may be stamped.
// Anything later means a broken device clock.
const MaxFuture = 2 * time.Minute

// MaxAge is how old a buffered reading may be and still be accepted.
const MaxAge = 7 * 24 * time.Hour

var (
	ErrNoDevice   = errors.New("missing device_id")
	ErrNoKind     = errors.New("missing or unknown kind")
	ErrNoPayload  = errors.New("payload does not match kind")
	ErrNoTopology = errors.New("missing substation_id")
	ErrFuture     = errors.New("event_time is in the future")
	ErrTooOld     = errors.New("event_time is older than the retention window")
	ErrNoSeq      = errors.New("missing seq")
)

// Validate checks one reading against the contract. now is the bridge clock.
func Validate(t *pb.Telemetry, now time.Time) error {
	if t.GetDeviceId() == "" {
		return ErrNoDevice
	}
	if t.GetSeq() == 0 {
		return ErrNoSeq
	}
	if t.GetSubstationId() == "" {
		return ErrNoTopology
	}
	ok := false
	switch t.GetKind() {
	case pb.DeviceKind_DEVICE_KIND_METER:
		ok = t.GetMeter() != nil && t.GetTransformerId() != ""
	case pb.DeviceKind_DEVICE_KIND_INVERTER:
		ok = t.GetInverter() != nil && t.GetTransformerId() != ""
	case pb.DeviceKind_DEVICE_KIND_CHARGER:
		ok = t.GetCharger() != nil
	case pb.DeviceKind_DEVICE_KIND_PMU:
		ok = t.GetPhasor() != nil
	default:
		return ErrNoKind
	}
	if !ok {
		return ErrNoPayload
	}
	ev := time.UnixMilli(t.GetEventTimeMs())
	if ev.After(now.Add(MaxFuture)) {
		return fmt.Errorf("%w: %s ahead", ErrFuture, ev.Sub(now).Round(time.Second))
	}
	if ev.Before(now.Add(-MaxAge)) {
		return ErrTooOld
	}
	return nil
}

// TopicFor routes a valid reading to its Kafka topic.
func TopicFor(t *pb.Telemetry) string {
	if t.GetKind() == pb.DeviceKind_DEVICE_KIND_PMU {
		return TopicPhasor
	}
	return TopicTelemetry
}
