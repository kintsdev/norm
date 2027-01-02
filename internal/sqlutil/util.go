package sqlutil

import (
	"fmt"
	"iter"
	"reflect"
	"slices"
	"strconv"
	"strings"
)

// SkipQuoted returns the index after the quoted text or comment that starts at s[i], and i when
// none starts there. It knows '...', E'...', "...", $tag$...$tag$, -- and nested /* */. Text that
// is never closed reaches to the end of s.
func SkipQuoted(s string, i int) int {
	switch s[i] { // small enough to be inlined, as callers ask for every byte
	case '\'', '"', '$', '-', '/':
		return skipQuoted(s, i)
	}
	return i
}

func skipQuoted(s string, i int) int {
	switch s[i] {
	case '\'', '"':
		quote := s[i]
		escapes := quote == '\'' && i > 0 && s[i-1]|0x20 == 'e' && (i == 1 || !isWordPart(s[i-2]))
		for j := i + 1; j < len(s); j++ {
			switch {
			case s[j] == '\\' && escapes:
				j++
			case s[j] == quote && j+1 < len(s) && s[j+1] == quote:
				j++
			case s[j] == quote:
				return j + 1
			}
		}
		return len(s)
	case '$':
		if i > 0 && isWordPart(s[i-1]) {
			return i
		}
		j := i + 1
		for j < len(s) && isWordPart(s[j]) && (j > i+1 || s[j] < '0' || s[j] > '9') {
			j++
		}
		if j == len(s) || s[j] != '$' {
			return i
		}
		tag := s[i : j+1]
		if end := strings.Index(s[j+1:], tag); end >= 0 {
			return j + 1 + end + len(tag)
		}
		return len(s)
	case '-':
		if !strings.HasPrefix(s[i:], "--") {
			return i
		}
		if end := strings.IndexByte(s[i:], '\n'); end >= 0 {
			return i + end
		}
		return len(s)
	case '/':
		if !strings.HasPrefix(s[i:], "/*") {
			return i
		}
		depth := 1
		for j := i + 2; j < len(s); j++ {
			if strings.HasPrefix(s[j:], "/*") {
				depth++
				j++
			} else if strings.HasPrefix(s[j:], "*/") {
				depth--
				j++
				if depth == 0 {
					return j + 1
				}
			}
		}
		return len(s)
	}
	return i
}

// Tokens yields the position and text of each token of sql: words, quoted text and single symbols.
// Whitespace and comments are left out.
func Tokens(sql string) iter.Seq2[int, string] {
	return func(yield func(int, string) bool) {
		for i := 0; i < len(sql); {
			end := SkipQuoted(sql, i)
			if end > i {
				comment := sql[i] == '-' || sql[i] == '/'
				if !comment && !yield(i, sql[i:end]) {
					return
				}
				i = end
				continue
			}
			end = i + 1
			if isWordPart(sql[i]) {
				for end < len(sql) && isWordPart(sql[end]) {
					end++
				}
			}
			if !strings.ContainsAny(sql[i:end], " \t\r\n\f\v") && !yield(i, sql[i:end]) {
				return
			}
			i = end
		}
	}
}

// IsReadOnly reports whether sql only reads, as far as its keywords tell
func IsReadOnly(sql string) bool {
	first := true
	for _, token := range Tokens(sql) {
		if first && token != "(" {
			if !slices.Contains([]string{"select", "with", "values", "table", "show", "explain"}, strings.ToLower(token)) {
				return false
			}
			first = false
		}
		switch len(token) { // the switch avoids lower-casing every token
		case 4, 5, 6:
			switch strings.ToLower(token) {
			case "insert", "update", "delete", "merge", "into", "share":
				return false
			}
		}
	}
	return !first
}

// SplitTopLevel splits s at each sep outside quotes, comments and parentheses
func SplitTopLevel(s string, sep byte) []string {
	var parts []string
	depth, start := 0, 0
	for i := 0; i < len(s); i++ {
		if end := SkipQuoted(s, i); end > i {
			i = end - 1
			continue
		}
		switch {
		case s[i] == '(':
			depth++
		case s[i] == ')':
			depth--
		case s[i] == sep && depth <= 0:
			parts = append(parts, s[start:i])
			start = i + 1
		}
	}
	return append(parts, s[start:])
}

// positions yields where b is in sql outside of quotes and comments
func positions(sql string, b byte) iter.Seq[int] {
	return func(yield func(int) bool) {
		for i := 0; i < len(sql); i++ {
			if end := SkipQuoted(sql, i); end > i {
				i = end - 1
			} else if sql[i] == b && !yield(i) {
				return
			}
		}
	}
}

// rewrite copies sql and calls fn at each trigger byte outside quotes and comments. fn writes the
// replacement and returns how many bytes of sql it stands for; 0 keeps the trigger as it is.
func rewrite(sql string, trigger byte, fn func(out *strings.Builder, i int) int) string {
	if strings.IndexByte(sql, trigger) < 0 {
		return sql
	}
	var out strings.Builder
	out.Grow(len(sql) + 16)
	copied := 0
	for i := range positions(sql, trigger) {
		if i >= copied { // not a part of the last replacement
			out.WriteString(sql[copied:i])
			copied = i + fn(&out, i)
		}
	}
	out.WriteString(sql[copied:])
	return out.String()
}

// QuoteIdentifier puts an identifier in double quotes and doubles those inside of it
func QuoteIdentifier(name string) string {
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}

// QuoteQualified quotes each part of a name such as schema.table
func QuoteQualified(name string) string {
	if strings.TrimSpace(name) == "" {
		return name
	}
	if !strings.Contains(name, ".") {
		return QuoteIdentifier(strings.TrimSpace(name))
	}
	parts := strings.Split(name, ".")
	for i, p := range parts {
		parts[i] = QuoteIdentifier(strings.TrimSpace(p))
	}
	return strings.Join(parts, ".")
}

// WritePlaceholder writes $n
func WritePlaceholder(out *strings.Builder, n int) {
	var buf [20]byte // stack buffer for itoa
	out.WriteByte('$')
	out.Write(strconv.AppendInt(buf[:0], int64(n), 10))
}

// ConvertQMarks numbers the '?' placeholders $start, $start+1, ... and returns how many there were.
// "??" stands for a literal '?', such as the JSONB operator. Existing $n stay untouched.
func ConvertQMarks(sql string, start int) (string, int) {
	if strings.IndexByte(sql, '?') < 0 {
		return sql, 0
	}
	// Almost every condition comes through here. Without the callback of rewrite, out is on the stack.
	var out strings.Builder
	out.Grow(len(sql) + 16)
	count, copied := 0, 0
	for i := range positions(sql, '?') {
		switch {
		case i < copied: // the second one of "??"
		case strings.HasPrefix(sql[i:], "??"):
			out.WriteString(sql[copied : i+1])
			copied = i + 2
		default:
			out.WriteString(sql[copied:i])
			WritePlaceholder(&out, start+count)
			count++
			copied = i + 1
		}
	}
	out.WriteString(sql[copied:])
	return out.String(), count
}

// UnescapeQMarks turns "??" into '?' in SQL without arguments, where a single '?' is no placeholder
func UnescapeQMarks(sql string) string {
	return rewrite(sql, '?', func(out *strings.Builder, i int) int {
		if !strings.HasPrefix(sql[i:], "??") {
			return 0
		}
		out.WriteByte('?')
		return 2
	})
}

// ConvertNamedToPgPlaceholders converts :name placeholders into $1, $2, ... and returns ordered args.
// Rules:
// - Named identifiers must match [A-Za-z_][A-Za-z0-9_]*
// - Occurrences inside quotes and comments are ignored
// - For slice/array values, expands to multiple placeholders separated by ", "
// - Repeated scalar names reuse the same placeholder index
// - Repeated slice names are not supported and will error to avoid ambiguous expansion
func ConvertNamedToPgPlaceholders(sql string, named map[string]any) (string, []any, error) {
	args := make([]any, 0, len(named))
	nameToIndex := map[string]int{}
	var err error
	converted := rewrite(sql, ':', func(out *strings.Builder, i int) int {
		if strings.HasPrefix(sql[i:], "::") { // Postgres cast
			out.WriteString("::")
			return 2
		}
		end := i + 1
		if end == len(sql) || !isIdentStart(sql[end]) {
			return 0
		}
		for end < len(sql) && isIdentPart(sql[end]) {
			end++
		}
		name := sql[i+1 : end]
		val, ok := named[name]
		index, seen := nameToIndex[name]
		switch {
		case err != nil: // keep the first error
		case !ok:
			err = fmt.Errorf("missing named param: %s", name)
		case !isSliceButNotBytes(val):
			if !seen {
				args = append(args, val)
				index = len(args)
				nameToIndex[name] = index
			}
			WritePlaceholder(out, index)
		case seen:
			err = fmt.Errorf("repeated slice named param not supported: %s", name)
		default:
			nameToIndex[name] = 0
			rv := reflect.ValueOf(val)
			out.WriteByte('(')
			if rv.Len() == 0 { // matches nothing, and is still valid SQL
				out.WriteString("NULL")
			}
			for k := range rv.Len() {
				if k > 0 {
					out.WriteString(", ")
				}
				args = append(args, rv.Index(k).Interface())
				WritePlaceholder(out, len(args))
			}
			out.WriteByte(')')
		}
		return end - i
	})
	if err != nil {
		return "", nil, err
	}
	return converted, args, nil
}

// RewritePlaceholders replaces each $n outside quotes and comments with what fn writes; rest is the
// SQL that follows it
func RewritePlaceholders(sql string, fn func(out *strings.Builder, n int, rest string)) string {
	return rewrite(sql, '$', func(out *strings.Builder, i int) int {
		end := i + 1
		for end < len(sql) && sql[end] >= '0' && sql[end] <= '9' {
			end++
		}
		n, err := strconv.Atoi(sql[i+1 : end])
		if err != nil || i > 0 && isWordPart(sql[i-1]) { // an identifier may contain '$'
			return 0
		}
		fn(out, n, sql[end:])
		return end - i
	})
}

// RenumberPlaceholders adds offset to all $N placeholders
func RenumberPlaceholders(sql string, offset int) string {
	if offset == 0 {
		return sql
	}
	return RewritePlaceholders(sql, func(out *strings.Builder, n int, _ string) { WritePlaceholder(out, n+offset) })
}

func isIdentStart(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || b == '_'
}

func isIdentPart(b byte) bool {
	return isIdentStart(b) || (b >= '0' && b <= '9')
}

// isWordPart is isIdentPart for SQL itself, where words may also hold non-ASCII letters
func isWordPart(b byte) bool { return isIdentPart(b) || b >= 0x80 }

func isSliceButNotBytes(v any) bool {
	rv := reflect.ValueOf(v)
	if rv.Kind() == reflect.Slice || rv.Kind() == reflect.Array {
		// exclude []byte
		if rv.Kind() == reflect.Slice && rv.Type().Elem().Kind() == reflect.Uint8 {
			return false
		}
		return true
	}
	return false
}
