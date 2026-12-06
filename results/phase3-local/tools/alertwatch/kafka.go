package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log"
	"net"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl/scram"
)

// secret is a password that never prints, so logging a config can't leak it.
type secret string

func (secret) String() string   { return "[redacted]" }
func (secret) GoString() string { return `"[redacted]"` }

// kafkaConfig is how alertwatch logs in to Kafka: SCRAM-SHA-512 over TLS, as
// every client of the backend's broker must (pulsesync-backend#79), with the
// read-only user bench by default.
type kafkaConfig struct {
	Brokers  []string
	Username string
	Password secret
	CAFile   string
}

// loadKafkaConfig fills in the password from the environment, named as the
// backend's services name it: KAFKA_SASL_PASSWORD, or the contents of the
// file named by KAFKA_SASL_PASSWORD_FILE, without its trailing line ending.
// It's never a flag, so it can't show in ps. brokers is comma-separated.
func loadKafkaConfig(brokers, user, caFile string, getenv func(string) string) (kafkaConfig, error) {
	c := kafkaConfig{Username: strings.TrimSpace(user), CAFile: strings.TrimSpace(caFile), Password: secret(getenv("KAFKA_SASL_PASSWORD"))}
	for _, b := range strings.Split(brokers, ",") {
		if b = strings.TrimSpace(b); b != "" {
			c.Brokers = append(c.Brokers, b)
		}
	}
	if file := strings.TrimSpace(getenv("KAFKA_SASL_PASSWORD_FILE")); file != "" {
		if c.Password != "" {
			return kafkaConfig{}, errors.New("kafka: set KAFKA_SASL_PASSWORD or KAFKA_SASL_PASSWORD_FILE, not both")
		}
		b, err := os.ReadFile(file)
		if err != nil {
			return kafkaConfig{}, fmt.Errorf("kafka: read KAFKA_SASL_PASSWORD_FILE: %w", err)
		}
		c.Password = secret(strings.TrimRight(string(b), "\r\n"))
	}
	switch {
	case len(c.Brokers) == 0:
		return kafkaConfig{}, errors.New("kafka: no brokers given (-kafka-brokers or KAFKA_BROKERS)")
	case c.Username == "":
		return kafkaConfig{}, errors.New("kafka: no user given (-kafka-user or KAFKA_SASL_USERNAME)")
	case c.Password == "":
		return kafkaConfig{}, errors.New("kafka: KAFKA_SASL_PASSWORD or KAFKA_SASL_PASSWORD_FILE is required")
	case c.CAFile == "":
		// The system's CAs would trust any public certificate for the
		// broker's name.
		return kafkaConfig{}, errors.New("kafka: a CA file is required (-kafka-ca or KAFKA_TLS_CA_FILE; the backend's infra/kafka-tls/ca.pem)")
	}
	return c, nil
}

// opts returns the client options that connect to the brokers with these
// credentials, verifying each broker's certificate against CAFile only.
func (c kafkaConfig) opts() ([]kgo.Opt, error) {
	pem, err := os.ReadFile(c.CAFile)
	if err != nil {
		return nil, fmt.Errorf("kafka: read CA file: %w", err)
	}
	tc := &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: x509.NewCertPool()}
	if !tc.RootCAs.AppendCertsFromPEM(pem) {
		return nil, fmt.Errorf("kafka: CA file %s has no PEM certificates", c.CAFile)
	}
	auth := scram.Auth{User: c.Username, Pass: string(c.Password)}
	return []kgo.Opt{
		kgo.SeedBrokers(c.Brokers...),
		// franz-go sets the ServerName to each broker's host.
		kgo.DialTLSConfig(tc),
		kgo.SASL(auth.AsSha512Mechanism()),
	}, nil
}

// checkTopic asks each partition leader of topic for its end offset. That
// needs Describe on the topic (which Read includes) and a connection to every
// leader, not only a seed broker. It doesn't prove Read itself: a user with
// Describe only passes, and fails at the first fetch instead.
func checkTopic(ctx context.Context, adm *kadm.Client, topic string) error {
	offsets, err := adm.ListEndOffsets(ctx, topic)
	if err != nil {
		return err
	}
	if err := offsets.Error(); err != nil {
		return err
	}
	if len(offsets[topic]) == 0 {
		return fmt.Errorf("topic %s has no partitions", topic)
	}
	return nil
}

// watchTopic runs check every interval, each with timeout to finish, until
// ctx ends. After misses failures in a row it calls lost and returns.
func watchTopic(ctx context.Context, interval, timeout time.Duration, misses int, check func(context.Context) error, lost func()) {
	t := time.NewTicker(interval)
	defer t.Stop()
	failed := 0
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		cctx, cancel := context.WithTimeout(ctx, timeout)
		err := check(cctx)
		cancel()
		switch {
		case ctx.Err() != nil:
			return
		case err == nil:
			failed = 0
		default:
			failed++
			log.Printf("kafka: check %d of %d failed: %v", failed, misses, err)
			if failed == misses {
				lost()
				return
			}
		}
	}
}

// isDataLoss reports whether err is the client's notice that a partition's
// log was truncated under it. The client has already moved on and keeps
// consuming, so it's worth a warning, not a stop.
func isDataLoss(err error) bool {
	var dl *kgo.ErrDataLoss
	return errors.As(err, &dl)
}

// fetchFailed reports whether a fetch error should stop the recording. The
// client retries retryable errors itself and hands back only those it won't
// retry, such as a topic it isn't authorized to read, so any error other than
// the recording ending or a data-loss notice is fatal: carrying on would
// record no Kafka alerts.
func fetchFailed(err error) bool {
	return err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) &&
		!errors.Is(err, kgo.ErrClientClosed) && !isDataLoss(err)
}

// checkLiveURL allows wss:// anywhere, but ws:// only to a loopback host: the
// first message carries a staff member's Firebase ID token, which must not
// cross a network unencrypted.
func checkLiveURL(raw string) error {
	u, err := url.Parse(raw)
	if err != nil {
		return fmt.Errorf("-live-url: %w", err)
	}
	switch u.Scheme {
	case "wss":
		return nil
	case "ws":
		h := u.Hostname()
		if ip := net.ParseIP(h); h == "localhost" || (ip != nil && ip.IsLoopback()) {
			return nil
		}
		return fmt.Errorf("-live-url: use wss:// for %s; ws:// is only for localhost, as it would send the ID token unencrypted", h)
	}
	return errors.New("-live-url must start with ws:// or wss://")
}

// patientFilter returns whether to record an alert for a patient: those whose
// ID starts with one of the comma-separated prefixes, or all if there are
// none. A run's patients are its seeded ones (eval-, evalb-), and the results
// directory is committed, so other patients' IDs must not land there.
func patientFilter(prefixes string) func(string) bool {
	var ps []string
	for _, p := range strings.Split(prefixes, ",") {
		if p = strings.TrimSpace(p); p != "" {
			ps = append(ps, p)
		}
	}
	return func(id string) bool {
		if len(ps) == 0 {
			return true
		}
		for _, p := range ps {
			if strings.HasPrefix(id, p) {
				return true
			}
		}
		return false
	}
}

// envOr returns the environment variable key, or def if it's unset or empty.
func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
