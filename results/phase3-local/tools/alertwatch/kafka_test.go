package main

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
)

func env(m map[string]string) func(string) string { return func(k string) string { return m[k] } }

func writeFile(t *testing.T, name, content string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestLoadKafkaConfig(t *testing.T) {
	pwFile := writeFile(t, "pw", "secret123\r\n")
	for _, c := range []struct {
		name              string
		brokers, user, ca string
		env               map[string]string
		want              kafkaConfig
		wantErr           string
	}{
		{name: "password from env", brokers: " a:9094, b:9094 ,", user: "bench", ca: "ca.pem",
			env:  map[string]string{"KAFKA_SASL_PASSWORD": "pw"},
			want: kafkaConfig{Brokers: []string{"a:9094", "b:9094"}, Username: "bench", Password: "pw", CAFile: "ca.pem"}},
		{name: "password from file without line ending", brokers: "a:9094", user: "bench", ca: "ca.pem",
			env:  map[string]string{"KAFKA_SASL_PASSWORD_FILE": pwFile},
			want: kafkaConfig{Brokers: []string{"a:9094"}, Username: "bench", Password: "secret123", CAFile: "ca.pem"}},
		{name: "both password settings", brokers: "a:9094", user: "bench", ca: "ca.pem",
			env: map[string]string{"KAFKA_SASL_PASSWORD": "pw", "KAFKA_SASL_PASSWORD_FILE": pwFile}, wantErr: "not both"},
		{name: "unreadable password file", brokers: "a:9094", user: "bench", ca: "ca.pem",
			env: map[string]string{"KAFKA_SASL_PASSWORD_FILE": filepath.Join(t.TempDir(), "missing")}, wantErr: "read KAFKA_SASL_PASSWORD_FILE"},
		{name: "no password", brokers: "a:9094", user: "bench", ca: "ca.pem", wantErr: "KAFKA_SASL_PASSWORD"},
		{name: "empty password file", brokers: "a:9094", user: "bench", ca: "ca.pem",
			env: map[string]string{"KAFKA_SASL_PASSWORD_FILE": writeFile(t, "empty", "\n")}, wantErr: "is required"},
		{name: "no CA", brokers: "a:9094", user: "bench",
			env: map[string]string{"KAFKA_SASL_PASSWORD": "pw"}, wantErr: "CA file is required"},
		{name: "no user", brokers: "a:9094", user: " ", ca: "ca.pem",
			env: map[string]string{"KAFKA_SASL_PASSWORD": "pw"}, wantErr: "no user"},
		{name: "no brokers", brokers: " , ", user: "bench", ca: "ca.pem",
			env: map[string]string{"KAFKA_SASL_PASSWORD": "pw"}, wantErr: "no brokers"},
	} {
		t.Run(c.name, func(t *testing.T) {
			got, err := loadKafkaConfig(c.brokers, c.user, c.ca, env(c.env))
			if c.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), c.wantErr) {
					t.Fatalf("err = %v, want one containing %q", err, c.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, c.want) {
				t.Errorf("config = %+v, want %+v", got, c.want)
			}
		})
	}
}

func caPEM(t *testing.T) string {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "test CA"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), IsCA: true,
		BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	return string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))
}

func TestKafkaConfigOpts(t *testing.T) {
	c := kafkaConfig{Brokers: []string{"a:9094"}, Username: "bench", Password: "pw"}

	c.CAFile = writeFile(t, "ca.pem", caPEM(t))
	opts, err := c.opts()
	if err != nil {
		t.Fatal(err)
	}
	// Seed brokers, TLS and SASL.
	if len(opts) != 3 {
		t.Errorf("got %d options, want 3", len(opts))
	}

	c.CAFile = writeFile(t, "bad.pem", "not a certificate\n")
	if _, err := c.opts(); err == nil || !strings.Contains(err.Error(), "no PEM certificates") {
		t.Errorf("non-PEM CA: err = %v", err)
	}

	c.CAFile = filepath.Join(t.TempDir(), "missing.pem")
	if _, err := c.opts(); err == nil || !strings.Contains(err.Error(), "read CA file") {
		t.Errorf("missing CA: err = %v", err)
	}
}

func TestFetchFailed(t *testing.T) {
	for _, c := range []struct {
		err  error
		want bool
	}{
		{nil, false},
		{context.Canceled, false},
		{context.DeadlineExceeded, false},
		{fmt.Errorf("poll: %w", context.Canceled), false},
		{kgo.ErrClientClosed, false},
		{kerr.TopicAuthorizationFailed, true},
		{kerr.SaslAuthenticationFailed, true},
		{errors.New("tls: failed to verify certificate"), true},
		// A notice: the client has already moved on (consumer.go).
		{&kgo.ErrDataLoss{Topic: "alerts", Partition: 3, ConsumedTo: 10, ResetTo: 5}, false},
	} {
		if got := fetchFailed(c.err); got != c.want {
			t.Errorf("fetchFailed(%v) = %v, want %v", c.err, got, c.want)
		}
	}
}

func TestPasswordNeverPrints(t *testing.T) {
	c, err := loadKafkaConfig("a:9094", "bench", "ca.pem", env(map[string]string{"KAFKA_SASL_PASSWORD": "hunter2"}))
	if err != nil {
		t.Fatal(err)
	}
	for _, verb := range []string{"%v", "%+v", "%#v", "%s"} {
		if out := fmt.Sprintf(verb, c); strings.Contains(out, "hunter2") {
			t.Errorf("Sprintf(%q) = %s, which shows the password", verb, out)
		}
	}
	if string(c.Password) != "hunter2" {
		t.Errorf("password = %q, want the value given", string(c.Password))
	}
}

func TestCheckLiveURL(t *testing.T) {
	for _, c := range []struct {
		url string
		ok  bool
	}{
		{"ws://localhost:8000/v1/live", true},
		{"ws://127.0.0.1:18000/v1/live", true},
		{"ws://[::1]:8000/v1/live", true},
		{"wss://api.example.org/v1/live", true},
		{"ws://api.example.org/v1/live", false},
		{"ws://10.0.0.5:8000/v1/live", false},
		{"ws://localhost.example.org/v1/live", false},
		{"http://localhost:8000/v1/live", false},
		{"localhost:8000", false},
	} {
		if err := checkLiveURL(c.url); (err == nil) != c.ok {
			t.Errorf("checkLiveURL(%q) = %v, want ok %v", c.url, err, c.ok)
		}
	}
}

func TestPatientFilter(t *testing.T) {
	ours := patientFilter(" eval-, evalb- ,")
	for id, want := range map[string]bool{
		"eval-pat-00001":  true,
		"evalb-pat-00001": true,
		"pat-00001":       false,
		"evalx-pat-1":     false,
		"":                false,
	} {
		if got := ours(id); got != want {
			t.Errorf("filter(%q) = %v, want %v", id, got, want)
		}
	}
	all := patientFilter("")
	if !all("pat-00001") || !all("") {
		t.Error("an empty prefix list should record every patient")
	}
}

// fakeKafka starts an in-process cluster with an alerts topic, and returns it
// with an admin client of it.
func fakeKafka(t *testing.T) (*kfake.Cluster, *kadm.Client) {
	t.Helper()
	c, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(3, "alerts"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	cl, err := kgo.NewClient(kgo.SeedBrokers(c.ListenAddrs()...), kgo.RetryTimeout(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	return c, kadm.NewClient(cl)
}

func TestCheckTopic(t *testing.T) {
	_, adm := fakeKafka(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := checkTopic(ctx, adm, "alerts"); err != nil {
		t.Errorf("checkTopic(alerts) = %v, want nil", err)
	}
	if err := checkTopic(ctx, adm, "missing"); err == nil {
		t.Error("checkTopic(missing) = nil, want an error")
	}
}

func TestWatchTopicNoticesALostBroker(t *testing.T) {
	c, adm := fakeKafka(t)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	lost := make(chan struct{})
	go watchTopic(ctx, 200*time.Millisecond, 200*time.Millisecond, 3, func(ctx context.Context) error { return checkTopic(ctx, adm, "alerts") },
		func() { close(lost) })

	// While the broker is up, the checks pass.
	select {
	case <-lost:
		t.Fatal("lost called while the broker was up")
	case <-time.After(1500 * time.Millisecond):
	}
	c.Close()
	start := time.Now()
	select {
	case <-lost:
		// Three checks 200 ms apart, each up to 200 ms.
		if d := time.Since(start); d < 400*time.Millisecond {
			t.Errorf("lost after %v, before three checks could fail", d)
		}
	case <-ctx.Done():
		t.Fatal("lost not called after the broker stopped")
	}
}

func TestWatchTopicStopsQuietlyWithTheRecording(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	called := false
	go func() {
		defer close(done)
		watchTopic(ctx, 50*time.Millisecond, 50*time.Millisecond, 3, func(context.Context) error { return errors.New("down") }, func() { called = true })
	}()
	// Cancel before three failures can add up.
	time.Sleep(120 * time.Millisecond)
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("watchTopic didn't return after its context ended")
	}
	if called {
		t.Error("lost called after the recording ended")
	}
}

func TestWatchTopicResetsOnSuccess(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	// Two failures, a success, then two more: never three in a row.
	results := []error{errors.New("x"), errors.New("x"), nil, errors.New("x"), errors.New("x"), nil}
	i := 0
	done := make(chan struct{})
	called := false
	go func() {
		defer close(done)
		watchTopic(ctx, 20*time.Millisecond, 20*time.Millisecond, 3, func(context.Context) error {
			if i >= len(results) {
				cancel()
				return nil
			}
			i++
			return results[i-1]
		}, func() { called = true })
	}()
	<-done
	if called {
		t.Error("lost called without three failures in a row")
	}
}
