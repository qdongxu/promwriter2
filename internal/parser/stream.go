package parser

import (
	"bufio"
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"

	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/value"
)

// Format selects exposition semantics.
type Format int

const (
	// FormatText is the Prometheus text exposition format
	// (text/plain; version=0.0.4). Timestamps are integer milliseconds.
	FormatText Format = iota
	// FormatOpenMetrics is the OpenMetrics text format. Timestamps are
	// float seconds, exemplars and the EOF marker are supported.
	FormatOpenMetrics
)

// Callbacks receive parsed data. Both callbacks are invoked serially, in body
// order. The labels.Labels and *Exemplar values passed to OnSample are only
// valid until the callback returns; keepers must copy what they retain.
type Callbacks struct {
	// OnSample is called once per sample line. lset always contains the
	// __name__ label plus the exposition labels, sorted. ts is the resolved
	// timestamp (exposed one if present, otherwise the scrape defaultTS);
	// hasTS reports whether the exposition carried an explicit timestamp.
	// An error aborts parsing (mirrors the strict failure semantics of the
	// reference parser: the whole scrape is rolled back by the caller).
	OnSample func(lset labels.Labels, v float64, ts int64, hasTS bool, exemplar *Exemplar) error
	// OnMetadata is called when a HELP/TYPE/UNIT comment is parsed, in body
	// order. A family may receive up to three callbacks (one per comment);
	// the receiver merges them. Streaming mid-scrape flushes can therefore
	// only attach metadata that appeared before the samples it carries.
	OnMetadata func(name string, md Metadata)
}

// maxLineLen caps a single logical line. Exposition lines are normally short;
// pathological label values are guarded by this limit so that a single
// unbounded line cannot grow the long-line buffer without control.
const maxLineLen = 16 << 20 // 16 MiB

// StreamParser parses an exposition body incrementally.
type StreamParser struct {
	r         io.Reader
	br        *bufio.Reader
	format    Format
	defaultTS int64

	sb    labels.ScratchBuilder
	exSB  labels.ScratchBuilder
	exRes Exemplar

	sawEOF  bool
	lineNum int

	longBuf []byte

	// Samples counts parsed sample lines.
	Samples int
}

// NewStream wraps r (the decompressed exposition body) for parsing.
func NewStream(r io.Reader, f Format, defaultTS int64) *StreamParser {
	return &StreamParser{
		r:         r,
		br:        bufio.NewReaderSize(r, 256<<10),
		format:    f,
		defaultTS: defaultTS,
		sb:        labels.NewScratchBuilder(16),
		exSB:      labels.NewScratchBuilder(8),
	}
}

// Parse consumes the stream and drives the callbacks. A malformed line makes
// Parse return an error; everything parsed before belongs to the caller (the
// scrape layer decides whether the partial data survives or is rolled back).
func (sp *StreamParser) Parse(cb Callbacks) error {
	for !sp.sawEOF {
		line, err := sp.readLine()
		if len(line) > 0 {
			if perr := sp.processLine(line, cb); perr != nil {
				return perr
			}
		}
		if err != nil {
			if err == io.EOF {
				break
			}
			return err
		}
	}
	return nil
}

// readLine returns the next line without its terminating '\n'. The returned
// slice is valid until the next call to readLine.
func (sp *StreamParser) readLine() ([]byte, error) {
	line, err := sp.br.ReadSlice('\n')
	if err == bufio.ErrBufferFull {
		sp.longBuf = append(sp.longBuf[:0], line...)
		for err == bufio.ErrBufferFull {
			if len(sp.longBuf) >= maxLineLen {
				return nil, fmt.Errorf("line %d: exceeds maximum line length %d bytes", sp.lineNum+1, maxLineLen)
			}
			line, err = sp.br.ReadSlice('\n')
			sp.longBuf = append(sp.longBuf, line...)
		}
		return sp.longBuf, err
	}
	return line, err
}

func (sp *StreamParser) processLine(raw []byte, cb Callbacks) error {
	sp.lineNum++
	line := raw
	// ReadSlice returns lines including the '\n' delimiter; strip the
	// terminator and an optional preceding '\r' (CRLF bodies).
	if n := len(line); n > 0 && line[n-1] == '\n' {
		line = line[:n-1]
		if n = len(line); n > 0 && line[n-1] == '\r' {
			line = line[:n-1]
		}
	} else if n := len(line); n > 0 && line[n-1] == '\r' {
		// Final line without '\n' but with '\r'.
		line = line[:n-1]
	}
	s := string(line)

	i := skipSpace(s, 0)
	if i >= len(s) {
		return nil
	}
	if s[i] == '#' {
		return sp.parseComment(s, i+1, cb)
	}
	return sp.parseSampleLine(s, i, cb)
}

func (sp *StreamParser) parseComment(s string, i int, cb Callbacks) error {
	i = skipSpace(s, i)
	if i >= len(s) {
		return nil // empty comment
	}
	keywordEnd := i
	for keywordEnd < len(s) && !isSpace(s[keywordEnd]) {
		keywordEnd++
	}
	keyword := s[i:keywordEnd]
	rest := s[keywordEnd:]

	switch keyword {
	case "HELP":
		name, text, err := parseHelpRest(rest)
		if err != nil {
			return fmt.Errorf("line %d: HELP: %w", sp.lineNum, err)
		}
		cb.OnMetadata(name, Metadata{Help: text})
	case "TYPE":
		name, typ, err := parseTypeRest(rest)
		if err != nil {
			return fmt.Errorf("line %d: TYPE: %w", sp.lineNum, err)
		}
		cb.OnMetadata(name, Metadata{Type: typ})
	case "UNIT":
		name, unit, err := parseUnitRest(rest)
		if err != nil {
			return fmt.Errorf("line %d: UNIT: %w", sp.lineNum, err)
		}
		cb.OnMetadata(name, Metadata{Unit: unit})
	case "EOF":
		sp.sawEOF = true
	default:
		// Plain comment; ignored.
	}
	return nil
}

func parseHelpRest(rest string) (string, string, error) {
	i := skipSpace(rest, 0)
	st := i
	for i < len(rest) && !isSpace(rest[i]) {
		i++
	}
	if st == i {
		return "", "", fmt.Errorf("missing metric name")
	}
	name := rest[st:i]
	// The help text is the remainder of the line; leading blanks after the
	// metric name are separators, trailing blanks are kept (reference
	// parser behaviour).
	text := strings.TrimLeft(rest[i:], " \t")
	return name, unescapeHelp(text), nil
}

func parseTypeRest(rest string) (string, model.MetricType, error) {
	i := skipSpace(rest, 0)
	st := i
	for i < len(rest) && !isSpace(rest[i]) {
		i++
	}
	if st == i {
		return "", "", fmt.Errorf("missing metric name")
	}
	name := rest[st:i]
	i = skipSpace(rest, i)
	tst := i
	for i < len(rest) && !isSpace(rest[i]) {
		i++
	}
	if tst == i {
		return "", "", fmt.Errorf("missing metric type")
	}
	typStr := rest[tst:i]
	i = skipSpace(rest, i)
	if i < len(rest) {
		return "", "", fmt.Errorf("unexpected trailing data in TYPE")
	}

	var typ model.MetricType
	switch typStr {
	case "counter":
		typ = model.MetricTypeCounter
	case "gauge":
		typ = model.MetricTypeGauge
	case "histogram":
		typ = model.MetricTypeHistogram
	case "gaugehistogram":
		typ = model.MetricTypeGaugeHistogram
	case "summary":
		typ = model.MetricTypeSummary
	case "stateset":
		typ = model.MetricTypeStateset
	case "info":
		typ = model.MetricTypeInfo
	case "unknown", "untyped":
		typ = model.MetricTypeUnknown
	default:
		return "", "", fmt.Errorf("unknown metric type %q", typStr)
	}
	return name, typ, nil
}

func parseUnitRest(rest string) (string, string, error) {
	i := skipSpace(rest, 0)
	st := i
	for i < len(rest) && !isSpace(rest[i]) {
		i++
	}
	if st == i {
		return "", "", fmt.Errorf("missing metric name")
	}
	name := rest[st:i]
	i = skipSpace(rest, i)
	tst := i
	for i < len(rest) && !isSpace(rest[i]) {
		i++
	}
	if tst == i {
		return "", "", fmt.Errorf("missing unit")
	}
	unit := rest[tst:i]
	i = skipSpace(rest, i)
	if i < len(rest) {
		return "", "", fmt.Errorf("unexpected trailing data in UNIT")
	}
	return name, unit, nil
}

func (sp *StreamParser) parseSampleLine(s string, i int, cb Callbacks) error {
	var name string
	var err error

	// Metric name: legacy bare name, bare quoted name, or the OpenMetrics
	// form where the quoted name is the first element inside the label
	// braces ({"quoted.name",label="v"}).
	brace := false
	if s[i] == '{' {
		brace = true
		i++
		if i >= len(s) || s[i] != '"' {
			return fmt.Errorf("line %d: expected quoted metric name after '{'", sp.lineNum)
		}
	}
	if s[i] == '"' {
		name, i, err = scanQuoted(s, i)
		if err != nil {
			return fmt.Errorf("line %d: %w", sp.lineNum, err)
		}
		if name == "" {
			return fmt.Errorf("line %d: empty quoted metric name", sp.lineNum)
		}
	} else {
		st := i
		if !isNameStart(s[i]) {
			return fmt.Errorf("line %d: invalid metric name start %q", sp.lineNum, s[i])
		}
		i++
		for i < len(s) && isNameChar(s[i]) {
			i++
		}
		name = s[st:i]
	}

	sp.sb.Reset()
	sp.sb.Add(labels.MetricName, name)

	i = skipSpace(s, i)
	if brace {
		// Optional comma separating the name from the labels.
		if i < len(s) && s[i] == ',' {
			i++
		}
		i, err = sp.parseLabelList(s, i, &sp.sb)
		if err != nil {
			return fmt.Errorf("line %d: %w", sp.lineNum, err)
		}
	} else if i < len(s) && s[i] == '{' {
		i, err = sp.parseLabelList(s, i+1, &sp.sb)
		if err != nil {
			return fmt.Errorf("line %d: %w", sp.lineNum, err)
		}
	}

	// Value.
	i = skipSpace(s, i)
	vst := i
	for i < len(s) && !isSpace(s[i]) && s[i] != '#' {
		i++
	}
	if vst == i {
		return fmt.Errorf("line %d: missing sample value", sp.lineNum)
	}
	val, err := parseValue(s[vst:i])
	if err != nil {
		return fmt.Errorf("line %d: %w", sp.lineNum, err)
	}

	// Optional timestamp.
	hasTS := false
	var ts int64
	i = skipSpace(s, i)
	if i < len(s) && s[i] != '#' {
		tst := i
		for i < len(s) && !isSpace(s[i]) && s[i] != '#' {
			i++
		}
		ts, err = parseTimestamp(s[tst:i], sp.format)
		if err != nil {
			return fmt.Errorf("line %d: %w", sp.lineNum, err)
		}
		hasTS = true
	}

	// Optional exemplar (OpenMetrics only).
	var ex *Exemplar
	i = skipSpace(s, i)
	if i < len(s) && s[i] == '#' {
		if sp.format != FormatOpenMetrics {
			return fmt.Errorf("line %d: unexpected trailing data after sample", sp.lineNum)
		}
		// An exemplar without its own timestamp defaults to the sample's
		// timestamp; if the sample lacks one, that is the scrape default.
		sampleEffTS := ts
		if !hasTS {
			sampleEffTS = sp.defaultTS
		}
		ex, i, err = sp.parseExemplar(s, i+1, sampleEffTS, hasTS)
		if err != nil {
			return fmt.Errorf("line %d: exemplar: %w", sp.lineNum, err)
		}
	}

	i = skipSpace(s, i)
	if i < len(s) {
		return fmt.Errorf("line %d: unexpected trailing data after sample", sp.lineNum)
	}

	if !hasTS {
		ts = sp.defaultTS
	}
	sp.sb.Sort()
	sp.Samples++
	return cb.OnSample(sp.sb.Labels(), val, ts, hasTS, ex)
}

// parseLabelList parses `label="value"[,...]}` starting just after '{'.
// It returns the index just after '}'.
func (sp *StreamParser) parseLabelList(s string, i int, sb *labels.ScratchBuilder) (int, error) {
	for {
		i = skipSpace(s, i)
		if i >= len(s) {
			return 0, fmt.Errorf("unterminated label set")
		}
		if s[i] == '}' {
			return i + 1, nil
		}

		var lname string
		var err error
		if s[i] == '"' {
			lname, i, err = scanQuoted(s, i)
			if err != nil {
				return 0, err
			}
		} else {
			st := i
			if !isLabelNameStart(s[i]) {
				return 0, fmt.Errorf("invalid label name start %q", s[i])
			}
			i++
			for i < len(s) && isLabelNameChar(s[i]) {
				i++
			}
			lname = s[st:i]
		}

		i = skipSpace(s, i)
		if i >= len(s) || s[i] != '=' {
			return 0, fmt.Errorf("expected '=' after label name %q", lname)
		}
		i++
		i = skipSpace(s, i)
		if i >= len(s) || s[i] != '"' {
			return 0, fmt.Errorf("expected quoted value for label %q", lname)
		}
		var lval string
		lval, i, err = scanQuoted(s, i)
		if err != nil {
			return 0, err
		}

		if lval != "" && lname != "" {
			sb.Add(lname, lval)
		}

		i = skipSpace(s, i)
		if i < len(s) && s[i] == ',' {
			i++
		}
		// Either '}' (loop top) or the next label name must follow.
	}
}

// parseExemplar parses ` {labels} value [ts]` starting just after '#'.
func (sp *StreamParser) parseExemplar(s string, i int, sampleTS int64, sampleHasTS bool) (*Exemplar, int, error) {
	i = skipSpace(s, i)
	if i >= len(s) || s[i] != '{' {
		return nil, 0, fmt.Errorf("expected '{' to start exemplar labels")
	}
	sp.exSB.Reset()
	i, err := sp.parseLabelList(s, i+1, &sp.exSB)
	if err != nil {
		return nil, 0, err
	}

	i = skipSpace(s, i)
	vst := i
	for i < len(s) && !isSpace(s[i]) {
		i++
	}
	if vst == i {
		return nil, 0, fmt.Errorf("missing exemplar value")
	}
	val, err := parseValue(s[vst:i])
	if err != nil {
		return nil, 0, err
	}

	i = skipSpace(s, i)
	exTS := sampleTS
	if sampleHasTS {
		exTS = sampleTS
	}
	if i < len(s) {
		tst := i
		for i < len(s) && !isSpace(s[i]) {
			i++
		}
		exTS, err = parseTimestamp(s[tst:i], FormatOpenMetrics)
		if err != nil {
			return nil, 0, err
		}
	}

	i = skipSpace(s, i)
	if i < len(s) {
		return nil, 0, fmt.Errorf("unexpected trailing data in exemplar")
	}

	sp.exSB.Sort()
	sp.exRes.Labels = sp.exSB.Labels()
	sp.exRes.Value = val
	sp.exRes.Timestamp = exTS
	return &sp.exRes, i, nil
}

// scanQuoted scans a double-quoted string starting at s[i] == '"'.
// It handles the \\, \" and \n escape sequences; any other escape is an error.
func scanQuoted(s string, i int) (string, int, error) {
	i++ // opening quote
	start := i
	hasEscape := false
	for {
		if i >= len(s) {
			return "", 0, fmt.Errorf("unterminated quoted string")
		}
		switch s[i] {
		case '"':
			v := s[start:i]
			if !hasEscape {
				return v, i + 1, nil
			}
			return unescapeLabelValue(s[start:i]), i + 1, nil
		case '\\':
			if i+1 >= len(s) {
				return "", 0, fmt.Errorf("unterminated escape sequence")
			}
			switch s[i+1] {
			case '\\', '"', 'n':
			default:
				return "", 0, fmt.Errorf("invalid escape sequence \\%c", s[i+1])
			}
			hasEscape = true
			i += 2
		default:
			i++
		}
	}
}

// unescapeLabelValue resolves \\, \" and \n escapes.
func unescapeLabelValue(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		if s[i] == '\\' && i+1 < len(s) {
			switch s[i+1] {
			case 'n':
				b.WriteByte('\n')
				i++
				continue
			case '\\', '"':
				b.WriteByte(s[i+1])
				i++
				continue
			}
		}
		b.WriteByte(s[i])
	}
	return b.String()
}

// unescapeHelp resolves the \\ and \n escapes allowed in HELP text.
func unescapeHelp(s string) string {
	if !strings.Contains(s, `\`) {
		return s
	}
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		if s[i] == '\\' && i+1 < len(s) {
			switch s[i+1] {
			case 'n':
				b.WriteByte('\n')
				i++
				continue
			case '\\':
				b.WriteByte('\\')
				i++
				continue
			}
		}
		b.WriteByte(s[i])
	}
	return b.String()
}

func parseValue(tok string) (float64, error) {
	// Reject hex/underscore float forms, mirroring the reference parser.
	if strings.ContainsAny(tok, "pP_") {
		return 0, fmt.Errorf("invalid value %q", tok)
	}
	v, err := strconv.ParseFloat(tok, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid value %q", tok)
	}
	if math.IsNaN(v) {
		v = math.Float64frombits(value.NormalNaN)
	}
	return v, nil
}

func parseTimestamp(tok string, f Format) (int64, error) {
	switch f {
	case FormatOpenMetrics:
		v, err := strconv.ParseFloat(tok, 64)
		if err != nil {
			return 0, fmt.Errorf("invalid timestamp %q", tok)
		}
		return int64(v * 1000), nil
	default:
		v, err := strconv.ParseInt(tok, 10, 64)
		if err != nil {
			return 0, fmt.Errorf("invalid timestamp %q", tok)
		}
		return v, nil
	}
}

func skipSpace(s string, i int) int {
	for i < len(s) && (s[i] == ' ' || s[i] == '\t') {
		i++
	}
	return i
}

func isSpace(c byte) bool { return c == ' ' || c == '\t' }

func isNameStart(c byte) bool {
	return c == '_' || c == ':' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
}

func isNameChar(c byte) bool {
	return isNameStart(c) || (c >= '0' && c <= '9')
}

func isLabelNameStart(c byte) bool {
	return c == '_' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
}

func isLabelNameChar(c byte) bool {
	return isLabelNameStart(c) || (c >= '0' && c <= '9')
}
