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

// initSQL is the DDL template. SQL replaces {{table}} with the quoted table
// name and {{index}} with the quoted index name.
//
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

// DistributedSQL returns SQL followed by a statement that turns the table into
// a Citus distributed table sharded by subject. It requires the citus
// extension and is safe to run again on an already distributed table. Set
// pgidem.Config.Distributed when using it.
func DistributedSQL(table string) (string, error) {
	ddl, err := SQL(table)
	if err != nil {
		return "", err
	}
	if table == "" {
		table = "pgidem_keys"
	}
	quoted, _ := store.QuoteTable(table) // already validated by SQL
	literal := "'" + strings.ReplaceAll(quoted, "'", "''") + "'"
	return ddl + `
SELECT create_distributed_table(` + literal + `, 'subject')
WHERE NOT EXISTS (SELECT FROM pg_dist_partition WHERE logicalrelid = ` + literal + `::regclass);
`, nil
}
