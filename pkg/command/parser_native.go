//go:build cgo

package command

import (
	"bytes"
	"strings"

	"github.com/pganalyze/pg_query_go/v6/parser"
)

func parsePostgres(sql string) ([]byte, error) {
	return parser.ParseToProtobuf(sql)
}

func plainInsertCount(data []byte) int {
	const whitespace = " \t\r\n\f"
	const keyword = "INSERT"

	for rest := data; len(rest) > 0; {
		fragment, tail, _ := bytes.Cut(rest, []byte(";"))
		rest = tail
		prefix := bytes.TrimLeft(fragment, whitespace)
		if len(prefix) == 0 {
			continue
		}

		if len(prefix) <= len(keyword) || !bytes.EqualFold(prefix[:len(keyword)], []byte(keyword)) {
			return 0
		}
	}

	if !validSQLText(data) {
		return 0
	}

	statements, err := parser.SplitWithParser(string(data), false)
	if err != nil {
		return 0
	}

	for _, stmt := range statements {
		stmt = strings.TrimLeft(stmt, whitespace)
		if len(stmt) <= len(keyword) || !strings.EqualFold(stmt[:len(keyword)], keyword) || !strings.ContainsRune(whitespace, rune(stmt[len(keyword)])) {
			return 0
		}
	}

	return len(statements)
}
