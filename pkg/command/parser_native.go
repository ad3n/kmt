//go:build cgo

package command

import "github.com/pganalyze/pg_query_go/v6/parser"

func parsePostgres(sql string) ([]byte, error) {
	return parser.ParseToProtobuf(sql)
}
