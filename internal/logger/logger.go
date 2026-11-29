package logger

import (
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type Level int32

const (
	LevelDebug Level = iota
	LevelInfo
	LevelWarn
	LevelError
	LevelFatal
	levelOff
)

const (
	lineWidth     = 100
	fieldSep      = "  "
	minScopeWidth = 8
)

var (
	mu sync.Mutex

	out = io.Writer(os.Stderr)

	minLevel atomic.Int32
	scopePad atomic.Int32
)

func init() {
	minLevel.Store(int32(LevelInfo))
	scopePad.Store(minScopeWidth)
}

func ParseLevel(s string) (Level, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "debug", "dbg":
		return LevelDebug, nil
	case "info", "inf", "":
		return LevelInfo, nil
	case "warn", "warning", "wrn":
		return LevelWarn, nil
	case "error", "err":
		return LevelError, nil
	case "fatal", "ftl":
		return LevelFatal, nil
	case "off", "none":
		return levelOff, nil
	}
	return LevelInfo, fmt.Errorf("unknown level %q", s)
}

func (l Level) tag() string {
	switch l {
	case LevelDebug:
		return "DBG"
	case LevelInfo:
		return "INF"
	case LevelWarn:
		return "WRN"
	case LevelError:
		return "ERR"
	case LevelFatal:
		return "FTL"
	}
	return "OFF"
}

func (l Level) String() string {
	switch l {
	case LevelDebug:
		return "debug"
	case LevelInfo:
		return "info"
	case LevelWarn:
		return "warn"
	case LevelError:
		return "error"
	case LevelFatal:
		return "fatal"
	}
	return "off"
}

func SetLevel(lv Level) { minLevel.Store(int32(lv)) }

func CurrentLevel() Level { return Level(minLevel.Load()) }

func Setup() {
	raw, ok := os.LookupEnv("LOG_LEVEL")
	if !ok || strings.TrimSpace(raw) == "" {
		return
	}

	lv, err := ParseLevel(raw)
	if err != nil {
		// out is not used here on purpose: Setup may run before output is
		// configured, and this must always be visible.
		fmt.Fprintf(os.Stderr, "logger: %v; keeping %s\n", err, CurrentLevel())
		return
	}

	SetLevel(lv)
}

type Logger struct {
	scope string
}

func New(scope string) *Logger {
	n := int32(len(scope))

	if n > scopePad.Load() {
		scopePad.Store(n)
	}

	return &Logger{scope: scope}
}

func (l *Logger) Debug(msg string, kv ...any) { l.log(LevelDebug, msg, kv) }
func (l *Logger) Info(msg string, kv ...any)  { l.log(LevelInfo, msg, kv) }
func (l *Logger) Warn(msg string, kv ...any)  { l.log(LevelWarn, msg, kv) }
func (l *Logger) Error(msg string, kv ...any) { l.log(LevelError, msg, kv) }

func (l *Logger) Fatal(msg string, kv ...any) {
	l.log(LevelFatal, msg, kv)
	os.Exit(1)
}

func (l *Logger) log(lv Level, msg string, kv []any) {
	if int32(lv) < minLevel.Load() {
		return
	}

	write(render(lv, l.scope, msg, kv, time.Now()))
}

func write(s string) {
	mu.Lock()
	defer mu.Unlock()

	_, _ = io.WriteString(out, s)
}

func render(lv Level, scope, msg string, kv []any, now time.Time) string {
	ts := now.Format("15:04:05")

	var head string
	if scope == "" {
		head = ts + " " + lv.tag() + " "
	} else {
		head = fmt.Sprintf("%s %s %-*s ", ts, lv.tag(), int(scopePad.Load()), scope)
	}

	fs := fields(kv)

	var b strings.Builder

	if len(fs) == 0 {
		b.WriteString(head)
		b.WriteString(msg)
		b.WriteByte('\n')
		return b.String()
	}

	// One line when the whole record fits the budget.
	if inline := strings.Join(fs, fieldSep); utf8len(head)+utf8len(msg)+len(fieldSep)+utf8len(inline) <= lineWidth {
		b.WriteString(head)
		b.WriteString(msg)
		b.WriteString(fieldSep)
		b.WriteString(inline)
		b.WriteByte('\n')
		return b.String()
	}

	// Otherwise the message gets its own line and the fields are packed
	// under it, indented to the message column.
	indent := strings.Repeat(" ", utf8len(head))
	b.WriteString(head)
	b.WriteString(msg)
	b.WriteByte('\n')

	line := indent
	for _, f := range fs {
		if len(line) > len(indent) && utf8len(line)+len(fieldSep)+utf8len(f) > lineWidth {
			b.WriteString(line)
			b.WriteByte('\n')
			line = indent
		}
		if len(line) > len(indent) {
			line += fieldSep
		}
		line += f
	}
	b.WriteString(line)
	b.WriteByte('\n')

	return b.String()
}

func fields(kv []any) []string {
	fs := make([]string, 0, len(kv)/2+1)

	for i := 0; i < len(kv); i += 2 {
		if i+1 == len(kv) {
			if err, ok := kv[i].(error); ok && err != nil {
				fs = append(fs, "err="+quote(err.Error()))
				continue
			}

			fs = append(fs, fmt.Sprintf("!BADKEY=%v", kv[i]))
			continue
		}
		fs = append(fs, field(kv[i], kv[i+1]))
	}

	return fs
}

func field(k, v any) string {
	key := fmt.Sprint(k)

	switch x := v.(type) {
	case nil:
		return key + "=null"
	case error:
		if x == nil {
			return key + "=null"
		}
		return key + "=" + quote(x.Error())
	case string:
		return key + "=" + quote(x)
	case fmt.Stringer:
		return key + "=" + quote(x.String())
	}

	return key + "=" + quote(fmt.Sprint(v))
}

func quote(s string) string {
	if s == "" || strings.ContainsAny(s, " \t\n\r\"=") {
		return strconv.Quote(s)
	}
	return s
}

func utf8len(s string) int {
	n := 0
	for range s {
		n++
	}
	return n
}
