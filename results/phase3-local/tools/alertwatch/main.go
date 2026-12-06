// alertwatch records every alert on the alerts topic and, with -token, on the
// API's live feed through Kong, as JSON Lines for latency analysis.
//
// It logs in to Kafka with SCRAM-SHA-512 over TLS (see kafka.go). It exits
// non-zero if it can't connect, log in or describe the topic at the start, if
// reading fails later, if the topic's leaders fail three checks in a row or a
// last check at the end, or if no alert was for the run's patients, so a run
// never looks complete without its Kafka alerts. Only alerts for the run's
// own patients (-patients) are recorded.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	pulsesyncv1 "github.com/HomeslicePorkchop/pulsesync-backend/gen/go/pulsesync/v1"
)

type rec struct {
	Source     string `json:"source"`
	AlertID    string `json:"alert_id"`
	PatientID  string `json:"patient_id"`
	SentAt     int64  `json:"sent_ns"`
	IngestedAt int64  `json:"ingested_ns"`
	ConsumedAt int64  `json:"consumed_ns"`
	DetectedAt int64  `json:"detected_ns"`
	RecordTS   int64  `json:"record_ns,omitempty"`
	ReceivedAt int64  `json:"received_ns"`
	// The rule's kind, which analyze.py names alerts other than the burst's
	// by: e.g. "heart_rate", "critical" and, for a windowed rule, its length.
	Metric   string  `json:"metric"`
	Severity string  `json:"severity"`
	WindowS  float64 `json:"window_s,omitempty"`
}

func of(src string, a *pulsesyncv1.Alert, recordTS, now time.Time) rec {
	h := a.GetHops()
	r := rec{Source: src, AlertID: a.GetAlertId(), PatientID: a.GetPatientId(),
		SentAt: h.GetSentAt().AsTime().UnixNano(), IngestedAt: h.GetIngestedAt().AsTime().UnixNano(),
		ConsumedAt: h.GetConsumedAt().AsTime().UnixNano(), DetectedAt: h.GetDetectedAt().AsTime().UnixNano(),
		ReceivedAt: now.UnixNano(),
		Metric:     strings.ToLower(strings.TrimPrefix(a.GetMetric().String(), "METRIC_")),
		Severity:   strings.ToLower(strings.TrimPrefix(a.GetSeverity().String(), "SEVERITY_"))}
	if w := a.GetWindow(); w != nil {
		r.WindowS = w.AsDuration().Seconds()
	}
	if !recordTS.IsZero() {
		r.RecordTS = recordTS.UnixNano()
	}
	return r
}

// dialLive opens the live feed. Redirects aren't followed: one could take the
// ID token, sent next, to a host checkLiveURL would refuse.
func dialLive(ctx context.Context, u, origin string) (*websocket.Conn, error) {
	ws, _, err := websocket.Dial(ctx, u, &websocket.DialOptions{
		HTTPClient: &http.Client{CheckRedirect: func(req *http.Request, _ []*http.Request) error {
			return fmt.Errorf("not following a redirect to %s", req.URL.Redacted())
		}},
		HTTPHeader: map[string][]string{"Origin": {origin}}})
	return ws, err
}

func main() {
	out := flag.String("out", "alerts.jsonl", "output file")
	dur := flag.Duration("duration", 3*time.Minute, "how long to record")
	tokenFile := flag.String("token", "", "Firebase ID token file; enables the live feed")
	wards := flag.String("wards", "", "comma-separated wards to subscribe to")
	liveURL := flag.String("live-url", "ws://localhost:8000/v1/live", "the API's live feed (wss://, or ws:// to localhost only)")
	origin := flag.String("origin", "http://localhost:5173", "Origin header for the live feed, one the API allows")
	patients := flag.String("patients", "eval-,evalb-", "comma-separated patient ID prefixes to record alerts for; empty records every patient")
	brokers := flag.String("kafka-brokers", envOr("KAFKA_BROKERS", "localhost:9094"), "comma-separated Kafka brokers (env KAFKA_BROKERS)")
	user := flag.String("kafka-user", envOr("KAFKA_SASL_USERNAME", "bench"), "Kafka SCRAM user (env KAFKA_SASL_USERNAME); the password comes from KAFKA_SASL_PASSWORD or KAFKA_SASL_PASSWORD_FILE")
	caFile := flag.String("kafka-ca", os.Getenv("KAFKA_TLS_CA_FILE"), "PEM file of the CA that signed the brokers' certificates (env KAFKA_TLS_CA_FILE)")
	flag.Parse()
	if err := checkLiveURL(*liveURL); err != nil {
		log.Fatal(err)
	}
	kc, err := loadKafkaConfig(*brokers, *user, *caFile, os.Getenv)
	if err != nil {
		log.Fatal(err)
	}
	kopts, err := kc.opts()
	if err != nil {
		log.Fatal(err)
	}
	ours := patientFilter(*patients)

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt)
	defer cancel()
	ctx, cancel2 := context.WithTimeout(ctx, *dur)
	defer cancel2()

	// Connect, log in and check the topic can be read before recording, so
	// a wrong password, CA, address or ACL fails at once rather than after
	// the run's load: the client retries connection and login failures
	// forever without reporting them to the poll loop.
	cl, err := kgo.NewClient(append(kopts, kgo.ConsumeTopics("alerts"),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtEnd()), kgo.FetchMaxWait(100*time.Millisecond))...)
	if err != nil {
		log.Fatal(err)
	}
	defer cl.Close()
	adm := kadm.NewClient(cl)
	who := strings.Join(kc.Brokers, ",") + " as " + kc.Username
	pctx, pcancel := context.WithTimeout(ctx, 15*time.Second)
	err = cl.Ping(pctx)
	if err == nil {
		err = checkTopic(pctx, adm, "alerts")
	}
	pcancel()
	if err != nil {
		cl.Close()
		log.Fatalf("kafka: can't read alerts from %s: %v", who, err)
	}
	log.Printf("kafka: connected to %s", who)

	f, err := os.Create(*out)
	if err != nil {
		log.Fatal(err)
	}
	defer f.Close()
	var mu sync.Mutex
	enc := json.NewEncoder(f)
	// write records r if it's for one of the run's patients, and reports
	// whether it did.
	write := func(r rec) bool {
		if !ours(r.PatientID) {
			return false
		}
		mu.Lock()
		_ = enc.Encode(r)
		mu.Unlock()
		return true
	}

	var failed atomic.Bool
	fail := func(format string, args ...any) {
		log.Printf(format, args...)
		failed.Store(true)
		cancel()
	}

	var wg sync.WaitGroup
	var liveN, liveSkipped atomic.Int64
	if *tokenFile != "" {
		tok, err := os.ReadFile(*tokenFile)
		if err != nil {
			log.Fatal(err)
		}
		ws, err := dialLive(ctx, *liveURL, *origin)
		if err != nil {
			log.Fatal("live: ", err)
		}
		ws.SetReadLimit(1 << 22)
		send := func(m *pulsesyncv1.LiveRequest) {
			b, _ := protojson.Marshal(m)
			if err := ws.Write(ctx, websocket.MessageText, b); err != nil {
				log.Fatal("live: ", err)
			}
		}
		send(&pulsesyncv1.LiveRequest{Request: &pulsesyncv1.LiveRequest_Auth{Auth: &pulsesyncv1.LiveAuth{Token: strings.TrimSpace(string(tok))}}})
		send(&pulsesyncv1.LiveRequest{Request: &pulsesyncv1.LiveRequest_Subscribe{Subscribe: &pulsesyncv1.LiveSubscribe{Wards: strings.Split(*wards, ",")}}})
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer ws.CloseNow()
			// A dropped live feed is logged, not fatal: the Kafka side is
			// what the run's results rest on.
			for {
				_, b, err := ws.Read(ctx)
				now := time.Now()
				if err != nil {
					if ctx.Err() == nil {
						log.Print("live: ", err)
					}
					return
				}
				var ev pulsesyncv1.LiveEvent
				if protojson.Unmarshal(b, &ev) != nil {
					continue
				}
				if s := ev.GetSubscribed(); s != nil {
					log.Printf("live: subscribed to %d patients", len(s.GetPatientIds()))
				}
				if a := ev.GetAlert(); a != nil {
					if write(of("live", a, time.Time{}, now)) {
						liveN.Add(1)
					} else {
						liveSkipped.Add(1)
					}
				}
			}
		}()
	}

	// The client retries a lost connection silently, so check every 5 s
	// that the topic's leaders still answer, and stop after three failures
	// in a row: alerts produced meanwhile would arrive late or not at all.
	// Each check may take 10 s, so a loaded stack isn't taken for a lost one.
	wg.Add(1)
	go func() {
		defer wg.Done()
		watchTopic(ctx, 5*time.Second, 10*time.Second, 3, func(ctx context.Context) error { return checkTopic(ctx, adm, "alerts") },
			func() { fail("kafka: lost %s", who) })
	}()

	// run.sh waits for this line before starting the load.
	log.Print("recording")
	n, skipped := 0, 0
	for ctx.Err() == nil {
		fs := cl.PollFetches(ctx)
		now := time.Now()
		fs.EachError(func(topic string, partition int32, err error) {
			switch {
			case fetchFailed(err):
				fail("kafka: fetch %s/%d: %v", topic, partition, err)
			case isDataLoss(err):
				log.Printf("kafka: warning: %v", err)
			}
		})
		fs.EachRecord(func(r *kgo.Record) {
			var a pulsesyncv1.Alert
			if proto.Unmarshal(r.Value, &a) == nil {
				if write(of("kafka", &a, r.Timestamp, now)) {
					n++
				} else {
					skipped++
				}
			}
		})
	}
	wg.Wait()
	log.Printf("kafka: recorded %d alerts, skipped %d for other patients", n, skipped)
	if *tokenFile != "" {
		log.Printf("live: recorded %d alerts, skipped %d for other patients", liveN.Load(), liveSkipped.Load())
	}
	if !failed.Load() {
		// The watchdog stops with the recording, so check once more: an
		// outage in its last seconds would otherwise go unreported, with
		// the alerts produced meanwhile never read.
		fctx, fcancel := context.WithTimeout(context.Background(), 10*time.Second)
		if err := checkTopic(fctx, adm, "alerts"); err != nil {
			log.Printf("kafka: final check failed: %v", err)
			failed.Store(true)
		}
		fcancel()
	}
	if n == 0 && skipped > 0 && !failed.Load() {
		// Alerts arrived, but none for the run's patients: -patients
		// doesn't match the seeded prefix.
		log.Printf("kafka: no alerts matched -patients %q; check it matches the run's device prefix", *patients)
		failed.Store(true)
	}
	if failed.Load() {
		cl.Close()
		_ = f.Close()
		log.Fatal("alertwatch: failed; the alerts recorded are incomplete")
	}
}
