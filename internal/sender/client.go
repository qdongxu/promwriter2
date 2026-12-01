// Package sender implements the Remote Write 2.0 client: sharded in-memory
// queues, watermark batching with per-request symbol tables, snappy block
// compression, the four reserved headers, and the spec's retry semantics.
package sender

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"strconv"
	"strings"
	"time"

	"promwriter/internal/observation"
)

// contentType is the RW2 protobuf content type (a reserved header).
const contentType = "application/x-protobuf;proto=io.prometheus.write.v2.Request"

// remoteWriteVersion is the RW2 protocol version header (reserved).
const remoteWriteVersion = "2.0.0"

// retryAfterCap bounds the Retry-After duration we are willing to honor (a
// single shard worker must not stall for minutes).
const retryAfterCap = 60 * time.Second

// Version is injected by main at startup (build-time version string).
var Version = "dev"

func userAgent() string { return "promwriter/" + Version }

// Client posts snappy-compressed RW2 request bodies with the spec's retry
// semantics: 4xx (except 429) are non-retryable (dropped), 429 respects
// Retry-After, 5xx and network errors retry with exponential backoff and
// jitter, exhausted attempts are dropped. A batch is never re-split between
// attempts.
type Client struct {
	url        string
	headers    map[string]string
	httpClient *http.Client
	timeout    time.Duration
	attempts   int
	minBackoff time.Duration
	maxBackoff time.Duration
	rng        *rand.Rand
	metrics    *observation.Metrics
	logger     *slog.Logger
}

// NewClient creates the RW2 HTTP client. A non-positive timeout falls back
// to 30s so a zero value can never produce an already-expired attempt
// context (config validation normally guarantees this).
func NewClient(url string, headers map[string]string, timeout time.Duration, attempts int, minBackoff, maxBackoff time.Duration, metrics *observation.Metrics, logger *slog.Logger) *Client {
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	if attempts < 1 {
		attempts = 1
	}
	return &Client{
		url:        url,
		headers:    headers,
		httpClient: &http.Client{Transport: &http.Transport{
			MaxIdleConns:        100,
			MaxIdleConnsPerHost: 100,
			IdleConnTimeout:     90 * time.Second,
		}},
		timeout:    timeout,
		attempts:   attempts,
		minBackoff: minBackoff,
		maxBackoff: maxBackoff,
		rng:        rand.New(rand.NewPCG(rand.Uint64(), rand.Uint64())),
		metrics:    metrics,
		logger:     logger,
	}
}

// Send delivers one request body, retrying per the retry matrix. It returns
// ok=true only when the remote acknowledged the request with 2xx. Dropped
// batches are counted and logged (promwriter is lossy by design); err is
// non-nil only when the context is done. Callers use ok to drive the shard
// circuit breaker (persistent delivery failure → stop batching, probe).
func (c *Client) Send(ctx context.Context, body []byte, samples int) (bool, error) {
	for attempt := 0; attempt < c.attempts; attempt++ {
		if attempt > 0 {
			backoff := c.backoff(attempt)
			select {
			case <-time.After(backoff):
			case <-ctx.Done():
				return false, ctx.Err()
			}
		}

		actx, cancel := context.WithTimeout(ctx, c.timeout)
		req, err := http.NewRequestWithContext(actx, http.MethodPost, c.url, bytes.NewReader(body))
		if err != nil {
			cancel()
			return false, fmt.Errorf("building request: %w", err)
		}
		req.Header.Set("Content-Type", contentType)
		req.Header.Set("Content-Encoding", "snappy")
		req.Header.Set("X-Prometheus-Remote-Write-Version", remoteWriteVersion)
		req.Header.Set("User-Agent", userAgent())
		for k, v := range c.headers {
			req.Header.Set(k, v)
		}

		resp, err := c.httpClient.Do(req)
		cancel()
		if err != nil {
			if ctx.Err() != nil {
				return false, ctx.Err()
			}
			c.logger.Warn("remote write network error", "attempt", attempt+1, "error", err)
			continue
		}
		// On rejections, read a bounded body prefix for diagnostics, then
		// drain the remainder so the connection can be reused.
		var rejectBody []byte
		if resp.StatusCode >= 400 && resp.StatusCode < 500 {
			rejectBody, _ = io.ReadAll(io.LimitReader(resp.Body, 1<<10))
		}
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4<<10))
		resp.Body.Close()

		switch {
		case resp.StatusCode >= 200 && resp.StatusCode < 300:
			c.metrics.SentRequests.Inc()
			c.metrics.SentSamples.Add(float64(samples))
			c.metrics.SentBytes.Add(float64(len(body)))
			return true, nil
		case resp.StatusCode == http.StatusTooManyRequests:
			if ra := parseRetryAfter(resp.Header.Get("Retry-After")); ra > 0 {
				c.sleepOrDone(ctx, ra)
			}
			c.logger.Warn("remote write throttled (429)", "attempt", attempt+1, "retry_after", resp.Header.Get("Retry-After"))
		case resp.StatusCode >= 400 && resp.StatusCode < 500:
			reason := dropReason(rejectBody)
			c.metrics.DroppedSamples.WithLabelValues(reason).Add(float64(samples))
			c.logger.Error("remote write rejected; batch dropped",
				"status", resp.StatusCode, "samples", samples, "reason", reason,
				"detail", snippet(rejectBody))
			return false, nil
		default: // 5xx and anything else unusual
			c.logger.Warn("remote write server error", "attempt", attempt+1, "status", resp.StatusCode)
		}
	}

	c.metrics.DroppedSamples.WithLabelValues("retries_exhausted").Add(float64(samples))
	c.logger.Error("remote write retries exhausted; batch dropped",
		"url", c.url, "attempts", c.attempts, "samples", samples)
	return false, nil
}

// backoff computes the exponential backoff with jitter for the given attempt
// (1-based): min(minBackoff * 2^(attempt-1), maxBackoff), jittered by a
// factor in [0.5, 1.5).
func (c *Client) backoff(attempt int) time.Duration {
	b := c.minBackoff
	for i := 1; i < attempt && b < c.maxBackoff; i++ {
		b *= 2
	}
	if b > c.maxBackoff {
		b = c.maxBackoff
	}
	f := 0.5 + c.rng.Float64()
	return time.Duration(float64(b) * f)
}

// dropReason classifies a 4xx rejection body. Prometheus rejects out of
// order and duplicate-timestamp samples with distinctive messages (when
// head has moved past the submitted timestamp); telling them apart from
// other client errors makes "why is my data missing" diagnosable from
// promwriter_dropped_samples_total alone.
func dropReason(body []byte) string {
	b := strings.ToLower(string(body))
	switch {
	case strings.Contains(b, "out of order"):
		return "out_of_order"
	case strings.Contains(b, "duplicate sample"):
		return "duplicate"
	default:
		return "non_retryable"
	}
}

// snippet renders a bounded, single-line summary of a rejection body for
// error logs.
func snippet(body []byte) string {
	s := strings.TrimSpace(strings.ReplaceAll(string(body), "\n", " "))
	if len(s) > 200 {
		s = s[:200] + "..."
	}
	return s
}

// sleepOrDone waits for d, or until the context is done.
func (c *Client) sleepOrDone(ctx context.Context, d time.Duration) {
	if d > retryAfterCap {
		d = retryAfterCap
	}
	select {
	case <-time.After(d):
	case <-ctx.Done():
	}
}

// parseRetryAfter parses the Retry-After header (delta-seconds form only).
func parseRetryAfter(v string) time.Duration {
	if v == "" {
		return 0
	}
	secs, err := strconv.Atoi(v)
	if err != nil || secs <= 0 {
		return 0
	}
	d := time.Duration(secs) * time.Second
	if d > retryAfterCap {
		d = retryAfterCap
	}
	return d
}
