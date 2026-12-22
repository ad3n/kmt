//go:build !cgo

package command

import "github.com/wasilibs/go-pgquery/parser"

func parsePostgres(sql string) ([]byte, error) {
	return parser.ParseToProtobuf(sql)
}

func plainInsertCount([]byte) int {
	return 0
}
