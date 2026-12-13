package command

import (
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
)

func RenderDiffSQL(report DiffReport) (string, error) {
	if report.Error != "" {
		return "", fmt.Errorf("cannot render SQL: %s", report.Error)
	}

	var script strings.Builder
	fmt.Fprintf(&script, "-- Target %q, source %q\n", report.Target, report.From)
	for _, entry := range report.Differences {
		if entry.Kind != "column" {
			return "", fmt.Errorf("SQL cannot reconcile %s %q", entry.Kind, entry.Name)
		}

		actions, err := columnActions(entry)
		if err != nil {
			return "", err
		}

		table := pgx.Identifier{report.Schema, entry.Table}.Sanitize()
		for _, action := range actions {
			fmt.Fprintf(&script, "ALTER TABLE %s %s;\n", table, action)
		}
	}

	return script.String(), nil
}

func columnActions(entry DiffEntry) ([]string, error) {
	name := pgx.Identifier{entry.Name}.Sanitize()
	source, target := entry.Source, entry.Target
	if (source != nil && source.Special != "") || (target != nil && target.Special != "") {
		return nil, fmt.Errorf("SQL cannot reconcile generated or identity column %q", entry.Name)
	}

	if source == nil {
		return []string{"DROP COLUMN " + name}, nil
	}

	if target == nil {
		action := "ADD COLUMN " + name + " " + source.Definition
		if source.Default != "" {
			action += " DEFAULT " + source.Default
		}

		if source.NotNull {
			action += " NOT NULL"
		}

		return []string{action}, nil
	}

	alter := "ALTER COLUMN " + name
	var actions []string
	typeChanged := source.Definition != target.Definition
	if typeChanged {
		if target.Default != "" {
			actions = append(actions, alter+" DROP DEFAULT")
		}

		actions = append(actions, alter+" TYPE "+source.Definition)
	}

	if source.Default != "" && (typeChanged || source.Default != target.Default) {
		actions = append(actions, alter+" SET DEFAULT "+source.Default)
	}

	if !typeChanged && source.Default == "" && target.Default != "" {
		actions = append(actions, alter+" DROP DEFAULT")
	}

	if source.NotNull != target.NotNull {
		action := alter + " DROP NOT NULL"
		if source.NotNull {
			action = alter + " SET NOT NULL"
		}

		actions = append(actions, action)
	}

	return actions, nil
}
