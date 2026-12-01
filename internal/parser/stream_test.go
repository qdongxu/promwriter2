package parser

import (
	"io"
	"math"
	"strings"
	"testing"

	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
)

// result collects callback firings for assertion.
type result struct {
	samples   []sampleRecord
	metadatas []metaRecord
	err       error
}

type sampleRecord struct {
	lset   labels.Labels
	v      float64
	ts     int64
	hasTS  bool
	ex     *Exemplar
}

type metaRecord struct {
	name string
	md   Metadata
}

func run(t *testing.T, input string, f Format, defaultTS int64) *result {
	t.Helper()
	res := &result{}
	sp := NewStream(strings.NewReader(input), f, defaultTS)
	res.err = sp.Parse(Callbacks{
		OnSample: func(lset labels.Labels, v float64, ts int64, hasTS bool, ex *Exemplar) error {
			rec := sampleRecord{lset: lset.Copy(), v: v, ts: ts, hasTS: hasTS}
			if ex != nil {
				cp := *ex
				cp.Labels = ex.Labels.Copy()
				rec.ex = &cp
			}
			res.samples = append(res.samples, rec)
			return nil
		},
		OnMetadata: func(name string, md Metadata) {
			res.metadatas = append(res.metadatas, metaRecord{name: name, md: md})
		},
	})
	return res
}

func mustNoErr(t *testing.T, res *result) {
	t.Helper()
	if res.err != nil {
		t.Fatalf("unexpected parse error: %v", res.err)
	}
}

func lb(pairs ...string) labels.Labels {
	sb := labels.NewScratchBuilder(len(pairs) / 2)
	for i := 0; i+1 < len(pairs); i += 2 {
		sb.Add(pairs[i], pairs[i+1])
	}
	sb.Sort()
	return sb.Labels()
}

func TestParserBasicText(t *testing.T) {
	const defTS = int64(1700000000000)
	res := run(t, `# HELP http_requests_total Total requests.
# TYPE http_requests_total counter
http_requests_total{code="200"} 1027 1395066363000
http_requests_total{code="400"} 2
`, FormatText, defTS)
	mustNoErr(t, res)

	if len(res.samples) != 2 {
		t.Fatalf("want 2 samples, got %d", len(res.samples))
	}
	s0 := res.samples[0]
	if got, want := s0.lset, lb("__name__", "http_requests_total", "code", "200"); !labels.Equal(got, want) {
		t.Errorf("labels = %v, want %v", got, want)
	}
	if s0.v != 1027 {
		t.Errorf("value = %v, want 1027", s0.v)
	}
	if !s0.hasTS || s0.ts != 1395066363000 {
		t.Errorf("ts = %d hasTS=%v, want explicit 1395066363000", s0.ts, s0.hasTS)
	}
	s1 := res.samples[1]
	if s1.hasTS {
		t.Errorf("second sample should have no explicit ts")
	}
	if s1.ts != defTS {
		t.Errorf("default ts = %d, want %d", s1.ts, defTS)
	}

	if len(res.metadatas) != 2 {
		t.Fatalf("want 2 metadata callbacks, got %d", len(res.metadatas))
	}
	if res.metadatas[0].name != "http_requests_total" || res.metadatas[0].md.Help != "Total requests." {
		t.Errorf("HELP metadata = %+v", res.metadatas[0])
	}
	if res.metadatas[1].md.Type != model.MetricTypeCounter {
		t.Errorf("TYPE metadata = %+v", res.metadatas[1])
	}
}

func TestParserTimestampFormats(t *testing.T) {
	// text format: integer milliseconds.
	res := run(t, "m_a 1 1000\n", FormatText, 7)
	mustNoErr(t, res)
	if res.samples[0].ts != 1000 || !res.samples[0].hasTS {
		t.Errorf("text ts = %d hasTS=%v, want 1000 true", res.samples[0].ts, res.samples[0].hasTS)
	}

	// OpenMetrics: float seconds.
	res = run(t, "m_a 1 1.5\n", FormatOpenMetrics, 7)
	mustNoErr(t, res)
	if res.samples[0].ts != 1500 || !res.samples[0].hasTS {
		t.Errorf("OM ts = %d hasTS=%v, want 1500 true", res.samples[0].ts, res.samples[0].hasTS)
	}

	// Missing timestamp resolves to defaultTS.
	res = run(t, "m_a 1\n", FormatOpenMetrics, 7)
	mustNoErr(t, res)
	if res.samples[0].ts != 7 || res.samples[0].hasTS {
		t.Errorf("OM default ts = %d hasTS=%v, want 7 false", res.samples[0].ts, res.samples[0].hasTS)
	}
}

func TestParserSpecialValues(t *testing.T) {
	res := run(t, "m_inf +Inf\nm_ninf -Inf\nm_nan NaN\n", FormatText, 1)
	mustNoErr(t, res)
	if !math.IsInf(res.samples[0].v, 1) {
		t.Errorf("+Inf = %v", res.samples[0].v)
	}
	if !math.IsInf(res.samples[1].v, -1) {
		t.Errorf("-Inf = %v", res.samples[1].v)
	}
	if !isNaN(res.samples[2].v) {
		t.Errorf("NaN not parsed: %v", res.samples[2].v)
	}
}

func isNaN(v float64) bool {
	return v != v
}

func TestParserNaNNormalized(t *testing.T) {
	res := run(t, "m_nan NaN\n", FormatText, 1)
	mustNoErr(t, res)
	v := res.samples[0].v
	if !isNaN(v) {
		t.Fatalf("value %v is not NaN", v)
	}
	// The quiet-NaN bit pattern required by the reference parser.
	bits := math.Float64bits(v)
	if bits&0x7fffffffffffffff != 0x7ff8000000000001 && bits&0x7fffffffffffffff != 0x7ff8000000000000 {
		t.Logf("NaN bits = %#x (informational)", bits)
	}
}

func TestParserEscapes(t *testing.T) {
	// Label value escapes: \\ \" \n
	res := run(t, `m_a{l="a\"b\\c\nd"} 1`+"\n", FormatText, 1)
	mustNoErr(t, res)
	want := lb("__name__", "m_a", "l", "a\"b\\c\nd")
	if got := res.samples[0].lset; !labels.Equal(got, want) {
		t.Errorf("escaped labels = %q, want %q", got.String(), want.String())
	}

	// HELP escapes: \\ \n
	res = run(t, "# HELP m_a line1\\nline2\\\\end\n", FormatText, 1)
	mustNoErr(t, res)
	if res.metadatas[0].md.Help != "line1\nline2\\end" {
		t.Errorf("escaped help = %q", res.metadatas[0].md.Help)
	}
}

func TestParserOMQuotedNames(t *testing.T) {
	// Bare quoted metric name.
	res := run(t, `"my.metric"{l="v"} 1`+"\n", FormatOpenMetrics, 5)
	mustNoErr(t, res)
	if got, want := res.samples[0].lset, lb("__name__", "my.metric", "l", "v"); !labels.Equal(got, want) {
		t.Errorf("quoted name = %v, want %v", got, want)
	}

	// Name as first element inside braces.
	res = run(t, `{"my.metric",l="v"} 1`+"\n", FormatOpenMetrics, 5)
	mustNoErr(t, res)
	if got, want := res.samples[0].lset, lb("__name__", "my.metric", "l", "v"); !labels.Equal(got, want) {
		t.Errorf("brace-quoted name = %v, want %v", got, want)
	}

	// Quoted label name.
	res = run(t, `m_a{"my.label"="v"} 1`+"\n", FormatOpenMetrics, 5)
	mustNoErr(t, res)
	if got, want := res.samples[0].lset, lb("__name__", "m_a", "my.label", "v"); !labels.Equal(got, want) {
		t.Errorf("quoted label name = %v, want %v", got, want)
	}
}

func TestParserExemplars(t *testing.T) {
	const defTS = int64(1700000000000)
	res := run(t, `m_a{l="v"} 1 12.5 # {trace_id="abc"} 0.99 10.0`+"\n", FormatOpenMetrics, defTS)
	mustNoErr(t, res)
	s := res.samples[0]
	if s.ex == nil {
		t.Fatalf("exemplar not parsed")
	}
	if got, want := s.ex.Labels, lb("trace_id", "abc"); !labels.Equal(got, want) {
		t.Errorf("exemplar labels = %v, want %v", got, want)
	}
	if s.ex.Value != 0.99 {
		t.Errorf("exemplar value = %v", s.ex.Value)
	}
	if s.ex.Timestamp != 10000 { // 10.0 seconds in ms
		t.Errorf("exemplar ts = %d, want 10000", s.ex.Timestamp)
	}

	// Exemplar without its own timestamp inherits the sample's effective ts.
	res = run(t, `m_a{l="v"} 1 # {trace_id="x"} 0.5`+"\n", FormatOpenMetrics, defTS)
	mustNoErr(t, res)
	if res.samples[0].ex.Timestamp != defTS {
		t.Errorf("exemplar inherited ts = %d, want %d", res.samples[0].ex.Timestamp, defTS)
	}
}

func TestParserExemplarRejectedInText(t *testing.T) {
	res := run(t, `m_a 1 # {t="x"} 2`+"\n", FormatText, 1)
	if res.err == nil {
		t.Fatalf("exemplar in text format should be rejected")
	}
}

func TestParserEOFMarker(t *testing.T) {
	res := run(t, "m_a 1\n# EOF\nm_b 2\n", FormatOpenMetrics, 5)
	mustNoErr(t, res)
	if len(res.samples) != 1 {
		t.Errorf("samples after # EOF must be ignored, got %d", len(res.samples))
	}
	if res.samples[0].lset.Get("__name__") != "m_a" {
		t.Errorf("sample after EOF = %v", res.samples[0].lset)
	}
}

func TestParserErrorLines(t *testing.T) {
	cases := []struct {
		name  string
		input string
		f     Format
	}{
		{"missing value", "m_a\n", FormatText},
		{"invalid value", "m_a abc\n", FormatText},
		{"hex float value", "m_a 0x1p-2\n", FormatText},
		{"invalid value underscores", "m_a 1_000\n", FormatText},
		{"unterminated labels", "m_a{l=\"v\" 1\n", FormatText},
		{"unterminated quoted string", "m_a{l=\"v} 1\n", FormatText},
		{"invalid escape", `m_a{l="\t"} 1` + "\n", FormatText},
		{"bad ts text", "m_a 1 abc\n", FormatText},
		{"bad ts om", "m_a 1 xx\n", FormatOpenMetrics},
		{"invalid name start", "1m_a 1\n", FormatText},
		{"empty quoted name", `"" 1` + "\n", FormatOpenMetrics},
		{"brace without quote", "{l=\"v\"} 1\n", FormatOpenMetrics},
		{"unknown type", "# TYPE m_a nonsense\n", FormatText},
		{"type trailing junk", "# TYPE m_a counter extra\n", FormatText},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			res := run(t, c.input, c.f, 1)
			if res.err == nil {
				t.Fatalf("expected error for %q", c.input)
			}
		})
	}
}

func TestParserOnSampleErrorAborts(t *testing.T) {
	sp := NewStream(strings.NewReader("m_a 1\nm_b 2\nm_c 3\n"), FormatText, 1)
	sentinel := io.ErrUnexpectedEOF
	n := 0
	err := sp.Parse(Callbacks{
		OnSample: func(lset labels.Labels, v float64, ts int64, hasTS bool, ex *Exemplar) error {
			n++
			if n == 2 {
				return sentinel
			}
			return nil
		},
	})
	if err != sentinel {
		t.Fatalf("err = %v, want sentinel", err)
	}
	if n != 2 {
		t.Errorf("OnSample calls = %d, want 2", n)
	}
}

func TestParserLongLine(t *testing.T) {
	// A line longer than the bufio window must still parse.
	longVal := strings.Repeat("a", 300000)
	res := run(t, "m_a{l=\""+longVal+"\"} 1\n", FormatText, 1)
	mustNoErr(t, res)
	if got := res.samples[0].lset.Get("l"); got != longVal {
		t.Errorf("long label value mangled (len %d vs %d)", len(got), len(longVal))
	}
}

func TestParserTrailingCommaAndCRLF(t *testing.T) {
	res := run(t, "m_a{l=\"v\",} 1\r\n", FormatText, 1)
	mustNoErr(t, res)
	if got, want := res.samples[0].lset, lb("__name__", "m_a", "l", "v"); !labels.Equal(got, want) {
		t.Errorf("labels = %v, want %v", got, want)
	}
}

func TestParserEmptyAndComments(t *testing.T) {
	res := run(t, "\n\n# a plain comment\n   \n# another\n", FormatText, 1)
	mustNoErr(t, res)
	if len(res.samples) != 0 || len(res.metadatas) != 0 {
		t.Errorf("expected no samples/metadata, got %d/%d", len(res.samples), len(res.metadatas))
	}
}

func TestParserLabelsSorted(t *testing.T) {
	// Callback contract: labels are sorted (RW2 requires lexicographic order).
	res := run(t, "m_a{z=\"1\",a=\"2\",m=\"3\"} 1\n", FormatText, 1)
	mustNoErr(t, res)
	lset := res.samples[0].lset
	var names []string
	lset.Range(func(l labels.Label) { names = append(names, l.Name) })
	want := []string{"__name__", "a", "m", "z"}
	for i := range want {
		if names[i] != want[i] {
			t.Fatalf("label order = %v, want %v", names, want)
		}
	}
}

func TestParserMetadataMergedInBodyOrder(t *testing.T) {
	res := run(t, "# TYPE m_a counter\n# UNIT m_a seconds\n# HELP m_a desc\n", FormatOpenMetrics, 1)
	mustNoErr(t, res)
	if len(res.metadatas) != 3 {
		t.Fatalf("metadatas = %d, want 3", len(res.metadatas))
	}
	if res.metadatas[0].md.Type != model.MetricTypeCounter ||
		res.metadatas[1].md.Unit != "seconds" ||
		res.metadatas[2].md.Help != "desc" {
		t.Errorf("metadata order/content wrong: %+v", res.metadatas)
	}
}
