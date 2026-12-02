package scrape

import (
	"compress/gzip"
	"context"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"strconv"
	"strings"
	"sync"

	"github.com/klauspost/compress/zstd"
	"github.com/prometheus/common/config"

	"promwriter/internal/discovery"
	"promwriter/internal/parser"
	"promwriter/internal/sink"
)

// acceptHeader offers OpenMetrics first, then the Prometheus text format
// (promwriter parses both with the same streaming grammar; protobuf
// exposition is a future addition).
const acceptHeader = "application/openmetrics-text;version=1.0.0;q=0.8,text/plain;version=0.0.4;q=0.5"

// acceptEncodingZstd prefers zstd over gzip with a strict quality gap:
// servers that negotiate by quality (RFC 9110 §12.5.3) and offer both
// algorithms pick zstd, gzip-only servers pick gzip, and servers with
// neither respond uncompressed. An equal-weight "zstd,gzip" would keep
// gzip winning on promhttp targets, whose negotiator breaks ties by the
// server's offer order (gzip before zstd).
const acceptEncodingZstd = "zstd, gzip;q=0.9"

// userAgentPrefix is the scraper's User-Agent.
var userAgentPrefix = "promwriter"

// Fetcher performs HTTP scrapes for one job. One http.Client per job,
// built from the job's HTTPClientConfig (TLS, auth, proxy all handled by
// prometheus/common).
type Fetcher struct {
	client     *http.Client
	compress   bool
	zstd       bool
	bodyLimit  int64 // decompressed bytes; 0 = unlimited
	jobName    string
	logger     *slog.Logger
}

// NewFetcher builds the job's fetcher.
func NewFetcher(jobName string, httpClientConfig config.HTTPClientConfig, compress, enableZstd bool, bodyLimit int64, logger *slog.Logger) (*Fetcher, error) {
	client, err := config.NewClientFromConfig(httpClientConfig, jobName, config.WithUserAgent(userAgent()))
	if err != nil {
		return nil, fmt.Errorf("job %q: building HTTP client: %w", jobName, err)
	}
	return &Fetcher{
		client:    client,
		compress:  compress,
		zstd:      enableZstd,
		bodyLimit: bodyLimit,
		jobName:   jobName,
		logger:    logger,
	}, nil
}

func userAgent() string {
	return userAgentPrefix + "/" + version
}

// version is injected by main at startup.
var version = "dev"

// SetVersion sets the User-Agent version string.
func SetVersion(v string) { version = v }

// zstdMaxWindow bounds the window size a zstd frame may declare. A frame
// declaring a larger window is rejected before it allocates, capping the
// amplification of a decompression bomb; total output remains bounded by
// the counting reader's body size limit.
const zstdMaxWindow = 8 << 20

// zstdDecoderPool recycles zstd decoders across scrapes.
// WithDecoderConcurrency(1) keeps decoding on the scraping goroutine;
// Reset(nil) releases the stream before the decoder returns to the pool.
var zstdDecoderPool = sync.Pool{
	New: func() any {
		d, err := zstd.NewReader(nil,
			zstd.WithDecoderConcurrency(1),
			zstd.WithDecoderMaxWindow(zstdMaxWindow),
		)
		if err != nil {
			panic(err)
		}
		return d
	},
}

// Scrape fetches one target and streams the body through the parser into
// the appender. The context must carry the scrape timeout.
func (f *Fetcher) Scrape(ctx context.Context, t *discovery.Target, scrapeStartTS int64, app *sink.Appender) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, t.URL, nil)
	if err != nil {
		return fmt.Errorf("building request: %w", err)
	}
	req.Header.Set("Accept", acceptHeader)
	switch {
	case f.compress && f.zstd:
		// Setting the header manually disables Go's transparent gzip
		// decompression; we decode explicitly below.
		req.Header.Set("Accept-Encoding", acceptEncodingZstd)
	case f.compress:
		req.Header.Set("Accept-Encoding", "gzip")
	default:
		req.Header.Set("Accept-Encoding", "identity")
	}
	req.Header.Set("X-Prometheus-Scrape-Timeout-Seconds", strconv.FormatFloat(t.Timeout.Seconds(), 'f', -1, 64))

	resp, err := f.client.Do(req)
	if err != nil {
		return fmt.Errorf("fetching %s: %w", t.URL, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("fetching %s: HTTP status %d", t.URL, resp.StatusCode)
	}

	body := io.Reader(resp.Body)
	switch enc := strings.TrimSpace(resp.Header.Get("Content-Encoding")); {
	case enc == "" || strings.EqualFold(enc, "identity"):
		// Uncompressed.
	case strings.EqualFold(enc, "gzip"):
		gr, err := gzip.NewReader(resp.Body)
		if err != nil {
			return fmt.Errorf("gzip: %w", err)
		}
		defer gr.Close()
		body = gr
	case strings.EqualFold(enc, "zstd"):
		if !f.zstd {
			// Parsing the raw frame would only surface a confusing
			// parser error; fail with the actual cause instead.
			return fmt.Errorf("zstd response from %s: enable_zstd is false for job %q", t.URL, f.jobName)
		}
		zr := zstdDecoderPool.Get().(*zstd.Decoder)
		defer zstdDecoderPool.Put(zr)
		if err := zr.Reset(resp.Body); err != nil {
			return fmt.Errorf("zstd: %w", err)
		}
		defer func() { _ = zr.Reset(nil) }()
		body = zr
	default:
		return fmt.Errorf("unsupported Content-Encoding %q from %s", enc, t.URL)
	}

	limit := f.bodyLimit
	if limit <= 0 {
		limit = math.MaxInt64
	}
	cr := &countingReader{r: body, limit: limit}

	format := parser.FormatText
	if ct := resp.Header.Get("Content-Type"); strings.Contains(ct, "openmetrics") {
		format = parser.FormatOpenMetrics
	}

	sp := parser.NewStream(cr, format, scrapeStartTS)
	if err := sp.Parse(parser.Callbacks{
		OnSample:   app.OnSample,
		OnMetadata: app.OnMetadata,
	}); err != nil {
		if cr.exceeded {
			return fmt.Errorf("body size limit exceeded (%d bytes) for %s", limit, t.URL)
		}
		return fmt.Errorf("parsing %s: %w", t.URL, err)
	}
	return nil
}

// countingReader counts decompressed bytes and errors out past the limit,
// cutting the stream early (better than the reference behavior of buffering
// the whole body first and checking afterwards).
type countingReader struct {
	r        io.Reader
	limit    int64
	n        int64
	exceeded bool
}

func (cr *countingReader) Read(p []byte) (int, error) {
	n, err := cr.r.Read(p)
	cr.n += int64(n)
	if cr.n > cr.limit {
		cr.exceeded = true
		return 0, fmt.Errorf("promwriter: body size limit exceeded")
	}
	return n, err
}
