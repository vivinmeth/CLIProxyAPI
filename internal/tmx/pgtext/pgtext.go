// Package pgtext makes text and JSON storable in Postgres, which refuses NUL and invalid UTF-8
// in TEXT and NUL (\u0000) and unpaired surrogates in JSONB. It changes nothing else, so values
// Postgres already accepts pass through unchanged.
package pgtext

import (
	"bytes"
	"strings"
	"unicode/utf8"

	"github.com/MoeForge/moego/json"
)

// Text makes a string storable in Postgres TEXT: valid UTF-8, no NUL bytes.
func Text(s string) string {
	if !utf8.ValidString(s) {
		s = strings.ToValidUTF8(s, "�")
	}
	if strings.IndexByte(s, 0) >= 0 {
		s = strings.ReplaceAll(s, "\x00", "")
	}
	return s
}

// JSON makes raw JSON storable as jsonb (which rejects \u0000 and invalid UTF-8). Invalid
// JSON is stored as a JSON string.
func JSON(raw []byte) []byte {
	b := sanitizeJSONEscapes([]byte(Text(string(raw))))
	if !json.Valid(b) {
		out, _ := json.Marshal(string(b))
		return out
	}
	return b
}

// sanitizeJSONEscapes rewrites the \u escapes jsonb rejects — \u0000 and unpaired surrogates —
// to �. It walks the document token by token, so an escaped backslash followed by "u0000"
// (literal text) is left alone, and structure and numbers are untouched.
func sanitizeJSONEscapes(b []byte) []byte {
	if !bytes.Contains(b, []byte(`\u`)) {
		return b
	}
	hex4 := func(i int) (rune, bool) {
		if i+6 > len(b) || b[i] != '\\' || b[i+1] != 'u' {
			return 0, false
		}
		var r rune
		for _, c := range b[i+2 : i+6] {
			switch {
			case c >= '0' && c <= '9':
				r = r<<4 | rune(c-'0')
			case c >= 'a' && c <= 'f':
				r = r<<4 | rune(c-'a'+10)
			case c >= 'A' && c <= 'F':
				r = r<<4 | rune(c-'A'+10)
			default:
				return 0, false
			}
		}
		return r, true
	}
	const repl = `�`
	out := make([]byte, 0, len(b))
	inString := false
	for i := 0; i < len(b); i++ {
		c := b[i]
		if !inString {
			if c == '"' {
				inString = true
			}
			out = append(out, c)
			continue
		}
		switch c {
		case '"':
			inString = false
			out = append(out, c)
		case '\\':
			r, ok := hex4(i)
			if !ok {
				out = append(out, c)
				if i+1 < len(b) {
					out = append(out, b[i+1])
					i++
				}
				continue
			}
			switch {
			case r == 0, r >= 0xDC00 && r <= 0xDFFF:
				out = append(out, repl...)
				i += 5
			case r >= 0xD800 && r <= 0xDBFF:
				if lo, ok2 := hex4(i + 6); ok2 && lo >= 0xDC00 && lo <= 0xDFFF {
					out = append(out, b[i:i+12]...)
					i += 11
				} else {
					out = append(out, repl...)
					i += 5
				}
			default:
				out = append(out, b[i:i+6]...)
				i += 5
			}
		default:
			out = append(out, c)
		}
	}
	return out
}
