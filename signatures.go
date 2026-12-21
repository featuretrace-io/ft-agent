package agent

import (
	"fmt"
	"hash/fnv"
	"path"
	"regexp"
	"strconv"
	"strings"
	"unicode/utf8"

	tracev1 "go.opentelemetry.io/proto/otlp/trace/v1"
)

// Error signatures counted before sampling (FeatureTrace roadmap 12, part 4).
//
// A failure is one of:
//
//   - an exception event on a span (OpenTelemetry's exception.type,
//     exception.message and exception.stacktrace);
//   - a span with an error status and a message (the FeatureTrace SDKs'
//     SetError), or an entry span that failed with nothing more to say
//     (an HTTP 5xx);
//   - an error or fatal log line, with its exception attributes when it has
//     them.
//
// Its signature is the service, the exception type, the message with ids,
// numbers, quoted values and addresses folded, and the first frame of the
// stack in the application's own code (without the line number, which moves
// with any edit). Each signature counts once per trace, so a span error and
// a log line that say the same thing are one failure:
//
//	error_signatures  {feature, service, version, signature, type, message, frame, kind}
//
// signature is a hash of the rest, which FeatureTrace keys on; kind says
// where the failure was read (exception, status, log). Past
// maxSignatures signatures in one interval, new ones count under
// otherSignature.
const (
	metricErrorSignatures = "error_signatures"

	maxSignatures  = 200
	otherSignature = "other"
	// The ingest API takes labels of up to 256 bytes.
	maxSigMessage = 200
	maxSigType    = 128
	maxSigFrame   = 160
)

const (
	failureException = "exception"
	failureStatus    = "status"
	failureLog       = "log"
)

// failure is one thing that went wrong, folded to its signature.
type failure struct {
	feature, service, version string
	kind, typ, message, frame string
}

// id is the signature: a hash of what tells two failures apart.
func (f failure) id() string {
	h := fnv.New64a()
	for _, s := range []string{f.service, f.typ, f.message, f.frame} {
		h.Write([]byte(s))
		h.Write([]byte{0})
	}
	return fmt.Sprintf("%016x", h.Sum64())
}

// richness: a failure that says more stands for the same failure read twice.
func (f failure) richness() int {
	n := 0
	if f.typ != "" {
		n += 2
	}
	if f.frame != "" {
		n++
	}
	return n
}

// failuresOfSpan reads a span's failures: its exception events, or else its
// error status.
func failuresOfSpan(h heldSpan) []failure {
	res := map[string]string{}
	collectAttrs(res, h.resource.GetAttributes())
	attrs := map[string]string{}
	collectAttrs(attrs, h.span.GetAttributes())
	base := failure{service: first(res["service.name"], attrs["service.name"]), version: versionOf(res, attrs)}

	var out []failure
	for _, ev := range h.span.GetEvents() {
		if ev.GetName() != "exception" {
			continue
		}
		ea := map[string]string{}
		collectAttrs(ea, ev.GetAttributes())
		f := base
		f.kind = failureException
		f.typ = cutLabel(strings.TrimSpace(ea["exception.type"]), maxSigType)
		f.message = foldMessage(ea["exception.message"])
		f.frame = appFrame(ea["exception.stacktrace"])
		if f.typ == "" && f.message == "" {
			continue
		}
		out = append(out, f)
	}
	if len(out) > 0 {
		return out
	}
	if h.span.GetStatus().GetCode() != tracev1.Status_STATUS_CODE_ERROR && !attrsFailed(attrs) {
		return nil
	}
	f := base
	f.kind = failureStatus
	if msg := foldMessage(h.span.GetStatus().GetMessage()); msg != "" {
		f.message = msg
		return []failure{f}
	}
	// Nothing said: an entry span still failed a request. A failed call out
	// says nothing the service it called does not say better.
	if !isEntry(h.span) {
		return nil
	}
	class, _ := statusOf(h.span, attrs)
	code := attrs["http.response.status_code"]
	if code == "" {
		code = attrs["http.status_code"]
	}
	if _, err := strconv.Atoi(code); err == nil {
		f.message = "HTTP " + code
	} else {
		f.message = "failed (" + class + ")"
	}
	f.frame = cutLabel(routeOf(h.span.GetName(), attrs), maxSigFrame)
	return []failure{f}
}

// failureOfLog reads an error or fatal log line.
func failureOfLog(h heldLog) (failure, bool) {
	attrs := map[string]string{}
	collectAttrs(attrs, h.record.GetAttributes())
	if !logFailed(h.record, attrs) {
		return failure{}, false
	}
	res := map[string]string{}
	collectAttrs(res, h.resource.GetAttributes())
	f := failure{
		service: first(res["service.name"], attrs["service.name"]),
		version: versionOf(res, attrs),
		kind:    failureLog,
		typ:     cutLabel(strings.TrimSpace(attrs["exception.type"]), maxSigType),
		message: foldMessage(first(attrs["exception.message"], bodyString(h.record.GetBody()))),
		frame:   appFrame(first(attrs["exception.stacktrace"], attrs["stack"])),
	}
	if f.typ == "" && f.message == "" {
		f.message = "error log without a message"
	}
	return f, true
}

// ── Folding a message ───────────────────────────────────────────────

var (
	// A quote that opens a value, not an apostrophe inside a word.
	sigQuoted = regexp.MustCompile("(^|[^\\pL\\pN])(?:\"[^\"]*\"|'[^']*'|`[^`]*`)")
	sigUUID   = regexp.MustCompile(`(?i)[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}`)
	sigEmail  = regexp.MustCompile(`[\w.+-]+@[\w-]+(?:\.[\w-]+)+`)
	sigURL    = regexp.MustCompile(`\b[a-z][a-z0-9+.-]*://[^\s"'<>]+`)
	sigHex    = regexp.MustCompile(`(?i)\b0x[0-9a-f]+\b|\b[0-9a-f]*[0-9][0-9a-f]*[a-f][0-9a-f]*\b|\b[0-9a-f]*[a-f][0-9a-f]*[0-9][0-9a-f]*\b`)
	sigNumber = regexp.MustCompile(`\d+(?:[.,:]\d+)*`)
	sigSpace  = regexp.MustCompile(`\s+`)
)

// foldMessage keeps what a message says and folds what changes from one
// occurrence to the next: quoted values, ids, addresses, numbers.
func foldMessage(message string) string {
	s := strings.TrimSpace(message)
	if i := strings.IndexByte(s, '\n'); i >= 0 {
		s = strings.TrimSpace(s[:i]) // a stack or a dump after the first line
	}
	s = sigQuoted.ReplaceAllString(s, "${1}{s}")
	s = sigUUID.ReplaceAllString(s, "{id}")
	s = sigURL.ReplaceAllString(s, "{url}")
	s = sigEmail.ReplaceAllString(s, "{email}")
	s = foldHexIDs(s)
	s = sigNumber.ReplaceAllString(s, "{n}")
	s = sigSpace.ReplaceAllString(s, " ")
	return cutLabel(strings.TrimSpace(s), maxSigMessage)
}

// foldHexIDs folds 0x addresses, and runs of hex digits of 8 or more that
// mix letters and digits (a hash, an object id), not words like "facade".
func foldHexIDs(s string) string {
	return sigHex.ReplaceAllStringFunc(s, func(m string) string {
		if strings.HasPrefix(strings.ToLower(m), "0x") || len(m) >= 8 {
			return "{id}"
		}
		return m
	})
}

// cutLabel cuts s to most bytes, on a character boundary.
func cutLabel(s string, most int) string {
	if len(s) <= most {
		return s
	}
	cut := most
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut]
}

// ── The application's own frame ─────────────────────────────────────

var (
	// at handler (/app/src/pay.ts:12:5), at /app/src/pay.ts:12:5,
	// at com.acme.Pay.charge(Pay.java:12)
	nodeOrJavaFrame = regexp.MustCompile(`^at (?:(.+?) \((.+?)\)|(.+?))$`)
	// File "/app/pay.py", line 12, in charge
	pythonFrame = regexp.MustCompile(`^File "([^"]+)", line \d+, in (.+)$`)
	// /app/main.go:58 +0x1d
	goFile = regexp.MustCompile(`^(/.+?\.go):\d+(?: \+0x[0-9a-f]+)?$`)
	// :12:5 or :12 at the end of a location
	lineSuffix = regexp.MustCompile(`(?::\d+){1,2}$`)
)

// libraryMarks are in the frames of runtimes and libraries.
var libraryMarks = []string{
	"node_modules", "node:", "internal/", "<anonymous>", "(native)",
	"site-packages", "dist-packages", "/usr/lib/", "/usr/local/lib/",
	"/pkg/mod/", "/usr/local/go/src/", "/go/src/runtime/", "runtime.", "runtime/debug.",
	"java.", "javax.", "jdk.", "sun.", "kotlin.", "org.springframework.", "org.apache.",
	"System.", "Microsoft.",
}

func isLibrary(s string) bool {
	for _, mark := range libraryMarks {
		if strings.Contains(s, mark) {
			return true
		}
	}
	return false
}

// appFrame is the first frame of a stack in the application's own code, as
// "function (dir/file)", or "" when there is none. Python writes the
// innermost frame last, the others first.
func appFrame(stack string) string {
	if strings.TrimSpace(stack) == "" {
		return ""
	}
	lines := strings.Split(stack, "\n")
	var frames []string
	python := false
	for i := 0; i < len(lines); i++ {
		line := strings.TrimSpace(lines[i])
		switch {
		case strings.HasPrefix(line, "at "):
			m := nodeOrJavaFrame.FindStringSubmatch(line)
			if m == nil {
				continue
			}
			if m[2] != "" {
				frames = append(frames, frameText(m[1], m[2]))
			} else if strings.HasSuffix(m[3], ")") && strings.Contains(m[3], "(") { // Java
				at := strings.LastIndexByte(m[3], '(')
				frames = append(frames, frameText(m[3][:at], strings.TrimSuffix(m[3][at+1:], ")")))
			} else {
				frames = append(frames, frameText("", m[3]))
			}
		case strings.HasPrefix(line, "File \""):
			if m := pythonFrame.FindStringSubmatch(line); m != nil {
				python = true
				frames = append(frames, frameText(m[2], m[1]))
			}
		case goFile.MatchString(line) && i > 0:
			// The function is on the line before: main.(*Server).charge(0xc0, ...)
			fn := strings.TrimSpace(lines[i-1])
			if at := strings.LastIndexByte(fn, '('); at > 0 && strings.HasSuffix(fn, ")") {
				fn = fn[:at]
			}
			frames = append(frames, frameText(fn, goFile.FindStringSubmatch(line)[1]))
		}
	}
	if python {
		for i, j := 0, len(frames)-1; i < j; i, j = i+1, j-1 {
			frames[i], frames[j] = frames[j], frames[i]
		}
	}
	for _, f := range frames {
		if f != "" && !isLibrary(f) {
			return cutLabel(f, maxSigFrame)
		}
	}
	return ""
}

// frameText is "fn (dir/file)": the last two parts of the path, without
// the line and column.
func frameText(fn, location string) string {
	location = lineSuffix.ReplaceAllString(strings.TrimSpace(location), "")
	dir, file := path.Split(location)
	short := file
	if parent := path.Base(strings.TrimSuffix(dir, "/")); parent != "" && parent != "." && parent != "/" {
		short = parent + "/" + file
	}
	fn = strings.TrimSpace(fn)
	if isLibrary(location) || (fn != "" && isLibrary(fn)) {
		return location + " " + fn // marked as a library either way
	}
	if fn == "" {
		return short
	}
	return fn + " (" + short + ")"
}
