package engine

import (
	"regexp"
	"strings"
)

var (
	// Text at the start of some SQL that is skipped as one piece, because a
	// semicolon in it does not end the statement: quoted text or a name.
	sqlQuoted = regexp.MustCompile(`(?s)^(?:[eE]'(?:[^'\\]|\\.)*'|'[^']*'|"[^"]*"|[\pL_][\pL\pN_$]*)`)
	sqlDollar = regexp.MustCompile(`^\$(?:[\pL_][\pL\pN_]*)?\$`) // opens $$text$$ or $tag$text$tag$
	sqlBlank  = regexp.MustCompile(`^(?:[\s\pZ]+|--[^\r\n]*)`)
)

// trimSemicolon cuts query at a semicolon that has only spaces, comments and
// more semicolons after it. A semicolon between two statements stays, so DuckDB
// rejects them.
func trimSemicolon(query string) string {
	end := -1
	for i := 0; i < len(query); {
		rest := query[i:]
		if n := len(sqlBlank.FindString(rest)) + commentLen(rest); n > 0 {
			i += n
			continue
		}
		if strings.HasPrefix(rest, "/*") {
			return query // the comment does not close, so DuckDB rejects the query
		}
		if rest[0] == ';' {
			if end < 0 {
				end = i
			}
			i++
			continue
		}
		end = -1
		n := max(1, len(sqlQuoted.FindString(rest)))
		if tag := sqlDollar.FindString(rest); tag != "" {
			if text, _, closed := strings.Cut(rest[len(tag):], tag); closed {
				n = len(text) + 2*len(tag)
			}
		}
		i += n
	}
	if end < 0 {
		return query
	}
	return query[:end]
}

// commentLen returns the length of the block comment that s starts with, or 0.
// DuckDB allows a comment inside a comment.
func commentLen(s string) int {
	if !strings.HasPrefix(s, "/*") {
		return 0
	}
	depth := 0
	for i := 0; i+1 < len(s); i++ {
		switch s[i : i+2] {
		case "/*":
			depth++
			i++
		case "*/":
			depth--
			i++
		}
		if depth == 0 {
			return i + 1
		}
	}
	return 0
}
