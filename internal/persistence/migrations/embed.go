// Package migrations embeds the goose SQL migrations so dfserver can apply
// them at startup without shipping loose files.
package migrations

import "embed"

// FS holds every *.sql migration in this directory.
//
//go:embed *.sql
var FS embed.FS
