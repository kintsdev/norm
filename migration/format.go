package migration

import (
	"sort"
	"strings"
)

// FormatPlan returns a human-friendly summary grouped by table and severity.
func FormatPlan(plan PlanResult) string {
	// group statements by table name
	type bucket struct {
		statements  []string
		unsafe      []string
		destructive []string
	}
	byTable := map[string]*bucket{}
	add := func(tbl string) *bucket {
		b := byTable[tbl]
		if b == nil {
			b = &bucket{}
			byTable[tbl] = b
		}
		return b
	}
	for _, s := range plan.Statements {
		tbl := extractTableName(s)
		add(tbl).statements = append(add(tbl).statements, s)
	}
	for _, s := range plan.UnsafeStatements {
		tbl := extractTableName(s)
		add(tbl).unsafe = append(add(tbl).unsafe, s)
	}
	for _, s := range plan.DestructiveStatements {
		tbl := extractTableName(s)
		add(tbl).destructive = append(add(tbl).destructive, s)
	}

	// order tables
	tables := make([]string, 0, len(byTable))
	for k := range byTable {
		tables = append(tables, k)
	}
	sort.Strings(tables)

	var sb strings.Builder
	list := func(title, indent string, items []string) {
		if len(items) == 0 {
			return
		}
		sb.WriteString(title)
		for _, item := range items {
			sb.WriteString(indent + "- " + item + "\n")
		}
	}
	sb.WriteString("Migration Plan\n")
	if len(plan.Warnings) > 0 {
		list("Warnings:\n", "  ", plan.Warnings)
		sb.WriteString("\n")
	}
	for _, t := range tables {
		b := byTable[t]
		sb.WriteString("[" + t + "]\n")
		list("  Statements:\n", "    ", b.statements)
		list("  Unsafe:\n", "    ", b.unsafe)
		list("  Destructive:\n", "    ", b.destructive)
		sb.WriteString("\n")
	}
	// global items
	for _, g := range []struct {
		title string
		items []string
	}{
		{"[tables]\n  Renames:\n", plan.TableRenames},
		{"[tables]\n  Drops:\n", plan.TableDrops},
		{"[indexes]\n  Drops:\n", plan.IndexDrops},
		{"[constraints]\n  Drops:\n", plan.ConstraintDrops},
	} {
		if len(g.items) > 0 {
			list(g.title, "    ", g.items)
			sb.WriteString("\n")
		}
	}
	return sb.String()
}

// extractTableName attempts to pull table identifier from SQL (CREATE/ALTER TABLE ...)
func extractTableName(sql string) string {
	s := strings.ToUpper(sql)
	idx := strings.Index(s, " TABLE ")
	if idx < 0 {
		return "global"
	}
	rest := strings.TrimSpace(sql[idx+len(" TABLE "):])
	// remove IF NOT EXISTS
	up := strings.ToUpper(rest)
	if strings.HasPrefix(up, "IF NOT EXISTS ") {
		rest = rest[len("IF NOT EXISTS "):]
	}
	// identifier ends at first space or '('
	end := len(rest)
	if i := strings.IndexAny(rest, " (\n\t"); i >= 0 {
		end = i
	}
	return strings.TrimSpace(rest[:end])
}
