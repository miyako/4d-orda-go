package orda

import (
	"bytes"
	"encoding/json"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode/utf16"
)

// Encoding rules shared by every ORDA client; checked against testdata/spec/vectors.json.

// P holds named values for a filter: P{"min": 2000} for "salary > :min".
type P map[string]any

// Date is a calendar day without a time zone, the way 4D stores dates.
type Date struct {
	Year  int
	Month time.Month
	Day   int
}

// DateOf returns the day of t in t's own time zone.
func DateOf(t time.Time) Date { y, m, d := t.Date(); return Date{y, m, d} }

// Time returns midnight UTC on that day.
func (d Date) Time() time.Time { return time.Date(d.Year, d.Month, d.Day, 0, 0, 0, 0, time.UTC) }
func (d Date) String() string  { return fmt.Sprintf("%04d-%02d-%02d", d.Year, d.Month, d.Day) }

// MarshalJSON writes the form used for filter values and function arguments.
func (d Date) MarshalJSON() ([]byte, error) { return []byte(`"` + d.String() + `T00:00:00Z"`), nil }

func (d Date) wire() string { return fmt.Sprintf("%d!%d!%d", d.Day, d.Month, d.Year) }

var (
	bangDate = regexp.MustCompile(`^(\d+)!(\d+)!(\d+)$`)
	isoDate  = regexp.MustCompile(`^(\d{4})-(\d\d)-(\d\d)`)
)

func decodeDate(text string) (Date, bool) {
	var y, m, d int
	if p := bangDate.FindStringSubmatch(text); p != nil {
		d, m, y = atoi(p[1]), atoi(p[2]), atoi(p[3])
	} else if p := isoDate.FindStringSubmatch(strings.Trim(text, "!")); p != nil {
		y, m, d = atoi(p[1]), atoi(p[2]), atoi(p[3])
	}
	return Date{y, time.Month(m), d}, y != 0 && m != 0 && d != 0
}

func atoi(s string) int { n, _ := strconv.Atoi(s); return n }

// pct percent-encodes everything but RFC 3986 unreserved characters.
func pct(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || strings.IndexByte("-._~", c) >= 0 {
			b.WriteByte(c)
		} else {
			fmt.Fprintf(&b, "%%%02X", c)
		}
	}
	return b.String()
}

func marshal(v any) ([]byte, error) {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, usage("cannot encode value: %v", err)
	}
	return bytes.TrimRight(b.Bytes(), "\n"), nil
}

// paramJSON is JSON in plain ASCII. 4D wraps $params in '...', so quotes inside strings must be \u escapes.
func paramJSON(v any) (string, error) {
	raw, err := marshal(v)
	if err != nil {
		return "", err
	}
	var b strings.Builder
	escaped := false
	for _, r := range string(raw) {
		switch {
		case escaped:
			escaped = false
			if r == '"' {
				b.WriteString("u0022")
			} else {
				b.WriteRune(r)
			}
		case r == '\\':
			escaped = true
			b.WriteRune(r)
		case r == '\'':
			b.WriteString(`\u0027`)
		case r > 0xFFFF:
			hi, lo := utf16.EncodeRune(r)
			fmt.Fprintf(&b, `\u%04x\u%04x`, hi, lo)
		case r > 126:
			fmt.Fprintf(&b, `\u%04x`, r)
		default:
			b.WriteRune(r)
		}
	}
	return b.String(), nil
}

var token = regexp.MustCompile(`'[^']*'|"[^"]*"|:([A-Za-z_]\w*|\d+)`)

// bind returns the $filter/$params query string. params is nil, a list, or named values.
func bind(where string, params any) (string, error) {
	var values []any
	var named map[string]any
	given := 0
	switch p := params.(type) {
	case nil:
	case []any:
		values, given = append(values, p...), len(p)
	case P:
		named, given = p, len(p)
	case map[string]any:
		named, given = p, len(p)
	default:
		return "", usage("Params must be []any or orda.P, not %T", params)
	}
	slots, used := map[string]int{}, map[int]bool{}
	var err error
	text := token.ReplaceAllStringFunc(where, func(m string) string {
		if m[0] != ':' {
			return m
		}
		name := m[1:]
		if name[0] >= '0' && name[0] <= '9' {
			if n := atoi(name); named == nil && n >= 1 && n <= given {
				used[n] = true
				return m
			}
		} else if v, ok := named[name]; ok {
			if slots[name] == 0 {
				values = append(values, v)
				slots[name] = len(values)
			}
			return ":" + strconv.Itoa(slots[name])
		}
		err = usage("no value for placeholder %s", m)
		return m
	})
	if err != nil {
		return "", err
	}
	if len(slots)+len(used) != given {
		return "", usage("some bound values are not used by the filter")
	}
	out := "$filter='" + pct(strings.NewReplacer("'", `\u0027`, `"`, `\u0022`).Replace(text)) + "'"
	if len(values) > 0 {
		j, err := paramJSON(values)
		if err != nil {
			return "", err
		}
		out += "&$params='" + pct(j) + "'"
	}
	return out, nil
}

func entityPath(dataclass, key string, bracket bool) string {
	if !bracket {
		return dataclass + "(" + pct(key) + ")"
	}
	var b strings.Builder
	for _, r := range key {
		if r < 32 || r == 127 || strings.ContainsRune(`'&"()[]/\`, r) {
			fmt.Fprintf(&b, `\u%04X`, r)
		} else {
			b.WriteRune(r)
		}
	}
	return dataclass + "[" + pct(b.String()) + "]"
}

const ident = `[\pL_][\pL\pN_]*`

var (
	nameRe   = regexp.MustCompile(`^` + ident + `$`)
	attrRe   = regexp.MustCompile(`^` + ident + `(\.` + ident + `)*$`)
	columnRe = regexp.MustCompile(`^(\*|` + ident + `(\.` + ident + `)*(\.\*)?)$`)
	orderRe  = regexp.MustCompile(`^` + ident + `(\.` + ident + `)*( +(?i:asc|desc))?$`)
)

func name(s, what string, re *regexp.Regexp) (string, error) {
	if !re.MatchString(s) {
		return "", usage("invalid %s %q", what, s)
	}
	return pct(s), nil
}

func attributes(columns []string) (string, error) {
	if len(columns) == 0 || len(columns) == 1 && columns[0] == "*" {
		return "", nil
	}
	enc := make([]string, len(columns))
	for i, c := range columns {
		var err error
		if enc[i], err = name(c, "column", columnRe); err != nil {
			return "", err
		}
	}
	return "$attributes=" + strings.Join(enc, ","), nil
}

func orderBy(order string) (string, error) {
	if order == "" {
		return "", nil
	}
	for _, part := range strings.Split(order, ",") {
		if _, err := name(strings.TrimSpace(part), "order", orderRe); err != nil {
			return "", err
		}
	}
	return "$orderby='" + pct(order) + "'", nil
}

func str(v any) string { s, _ := v.(string); return s }

func integer(v any) int64 {
	n, _ := v.(json.Number)
	i, err := n.Int64()
	if err != nil {
		f, _ := n.Float64()
		return int64(f)
	}
	return i
}
