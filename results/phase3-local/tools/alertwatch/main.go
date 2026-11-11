// alertwatch records every alert on the alerts topic and, with -token, on the
// API's live feed through Kong, as JSON Lines for latency analysis.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"log"
	"os"
	"os/signal"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"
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
}

func of(src string, a *pulsesyncv1.Alert, recordTS, now time.Time) rec {
	h := a.GetHops()
	r := rec{Source: src, AlertID: a.GetAlertId(), PatientID: a.GetPatientId(),
		SentAt: h.GetSentAt().AsTime().UnixNano(), IngestedAt: h.GetIngestedAt().AsTime().UnixNano(),
		ConsumedAt: h.GetConsumedAt().AsTime().UnixNano(), DetectedAt: h.GetDetectedAt().AsTime().UnixNano(),
		ReceivedAt: now.UnixNano()}
	if !recordTS.IsZero() {
		r.RecordTS = recordTS.UnixNano()
	}
	return r
}

func main() {
	out := flag.String("out", "alerts.jsonl", "output file")
	dur := flag.Duration("duration", 3*time.Minute, "how long to record")
	tokenFile := flag.String("token", "", "Firebase ID token file; enables the live feed")
	wards := flag.String("wards", "", "comma-separated wards to subscribe to")
	flag.Parse()

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt)
	defer cancel()
	ctx, cancel2 := context.WithTimeout(ctx, *dur)
	defer cancel2()

	f, err := os.Create(*out)
	if err != nil {
		log.Fatal(err)
	}
	defer f.Close()
	var mu sync.Mutex
	enc := json.NewEncoder(f)
	write := func(r rec) { mu.Lock(); _ = enc.Encode(r); mu.Unlock() }

	var wg sync.WaitGroup
	if *tokenFile != "" {
		tok, err := os.ReadFile(*tokenFile)
		if err != nil {
			log.Fatal(err)
		}
		ws, _, err := websocket.Dial(ctx, "ws://localhost:8000/v1/live", &websocket.DialOptions{
			HTTPHeader: map[string][]string{"Origin": {"http://localhost:5173"}}})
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
					write(of("live", a, time.Time{}, now))
				}
			}
		}()
	}

	cl, err := kgo.NewClient(kgo.SeedBrokers("localhost:9094"), kgo.ConsumeTopics("alerts"),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtEnd()), kgo.FetchMaxWait(100*time.Millisecond))
	if err != nil {
		log.Fatal(err)
	}
	defer cl.Close()
	n := 0
	for ctx.Err() == nil {
		fs := cl.PollFetches(ctx)
		now := time.Now()
		fs.EachRecord(func(r *kgo.Record) {
			var a pulsesyncv1.Alert
			if proto.Unmarshal(r.Value, &a) == nil {
				write(of("kafka", &a, r.Timestamp, now))
				n++
			}
		})
	}
	wg.Wait()
	log.Printf("recorded %d alerts from kafka", n)
}
