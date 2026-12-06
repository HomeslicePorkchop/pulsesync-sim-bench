package main

import (
	"encoding/json"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	pulsesyncv1 "github.com/HomeslicePorkchop/pulsesync-backend/gen/go/pulsesync/v1"
)

// The record names the alert's rule, so analyze.py can tell the burst's
// alerts from others.
func TestRecordNamesTheRule(t *testing.T) {
	sent := time.Unix(100, 5)
	hops := &pulsesyncv1.HopTimestamps{SentAt: timestamppb.New(sent)}
	for _, tc := range []struct {
		name string
		a    *pulsesyncv1.Alert
		want string
	}{
		{"instant", &pulsesyncv1.Alert{AlertId: "a1", PatientId: "eval-pat-00001", Hops: hops,
			Metric: pulsesyncv1.Metric_METRIC_SPO2, Severity: pulsesyncv1.Severity_SEVERITY_CRITICAL},
			`"metric":"spo2","severity":"critical"}`},
		{"windowed", &pulsesyncv1.Alert{AlertId: "a2", PatientId: "eval-pat-00001", Hops: hops,
			Metric: pulsesyncv1.Metric_METRIC_HEART_RATE, Severity: pulsesyncv1.Severity_SEVERITY_WARNING,
			Window: durationpb.New(7500 * time.Millisecond)},
			`"metric":"heart_rate","severity":"warning","window_s":7.5}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := of("kafka", tc.a, time.Time{}, sent.Add(time.Millisecond))
			if r.SentAt != sent.UnixNano() {
				t.Errorf("sent_ns = %d, want %d", r.SentAt, sent.UnixNano())
			}
			b, err := json.Marshal(r)
			if err != nil {
				t.Fatal(err)
			}
			if got := string(b); len(got) < len(tc.want) || got[len(got)-len(tc.want):] != tc.want {
				t.Errorf("record = %s, want it to end with %s", got, tc.want)
			}
		})
	}
}
