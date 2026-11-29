// Package schema provides the DDL for the pgidem table.
//
// pgidem never creates tables on its own. Add the output of SQL to your
// migrations, or run it once at startup.
package schema

import (
	_ "embed"
	"strings"

	"github.com/Gliese436/pgidem/internal/store"
)

//go:embed 001_init.sql
var initSQL string

// SQL returns the DDL for table, which may be schema-qualified. Pass "" for
// pgidem.DefaultTable. The statements are idempotent (IF NOT EXISTS).
func SQL(table string) (string, error) {
	if table == "" {
		table = "pgidem_keys" // keep in sync with pgidem.DefaultTable
	}
	quoted, err := store.QuoteTable(table)
	if err != nil {
		return "", err
	}
	base := table[strings.LastIndexByte(table, '.')+1:]
	// The index is created in the table's schema, so only its own name is quoted.
	index, err := store.QuoteTable(base + "_expires_at_idx")
	if err != nil {
		return "", err
	}
	return strings.NewReplacer("{{table}}", quoted, "{{index}}", index).Replace(initSQL), nil
}
