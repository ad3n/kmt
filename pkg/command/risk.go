package command

import (
	"context"
	"errors"
	"slices"

	"github.com/ad3n/kmt/v3/pkg/config"
	pg "github.com/pganalyze/pg_query_go/v6"
)

type (
	RiskFinding struct {
		File      string `json:"file"`
		Severity  string `json:"severity"`
		Code      string `json:"code"`
		Message   string `json:"message"`
		Statement int    `json:"statement,omitempty"`
	}

	RiskReport struct {
		Plan     MigrationPlan `json:"plan"`
		Findings []RiskFinding `json:"findings"`
		Blocked  bool          `json:"blocked"`
	}
)

func statementRisks(file string, statements []*pg.RawStmt) []RiskFinding {
	findings := []RiskFinding{}
	for i, stmt := range statements {
		add := func(severity, code, message string) {
			findings = append(findings, RiskFinding{File: file, Statement: i + 1, Severity: severity, Code: code, Message: message})
		}
		node := stmt.Stmt
		switch {
		case node.GetDropStmt() != nil || node.GetDropdbStmt() != nil || node.GetDropRoleStmt() != nil:
			add("high", "drop", "Dropping an object can destroy data or break dependencies")
		case node.GetTruncateStmt() != nil:
			add("high", "truncate", "TRUNCATE removes all rows and takes an exclusive lock")
		case node.GetDeleteStmt() != nil && node.GetDeleteStmt().WhereClause == nil:
			add("high", "delete_all", "DELETE has no WHERE clause")
		case node.GetUpdateStmt() != nil && node.GetUpdateStmt().WhereClause == nil:
			add("high", "update_all", "UPDATE has no WHERE clause")
		case node.GetIndexStmt() != nil && !node.GetIndexStmt().Concurrent:
			add("review", "index_lock", "Index creation can block writes")
		case node.GetIndexStmt() != nil:
			add("review", "concurrent_index", "Check transaction boundaries for CREATE INDEX CONCURRENTLY")
		case node.GetAlterTableStmt() != nil:
			for _, cmd := range node.GetAlterTableStmt().Cmds {
				switch cmd.GetAlterTableCmd().GetSubtype() {
				case pg.AlterTableType_AT_DropColumn:
					add("high", "drop_column", "Dropping a column discards its data")
				case pg.AlterTableType_AT_AlterColumnType:
					add("high", "alter_type", "Type conversion may rewrite the table or lose data")
				case pg.AlterTableType_AT_DropConstraint, pg.AlterTableType_AT_DropNotNull:
					add("review", "weaken_constraint", "Review reduced integrity guarantees")
				default:
					add("review", "alter_table", "Check table lock duration and existing row validation")
				}
			}
		case node.GetDoStmt() != nil || node.GetCallStmt() != nil || node.GetCreateFunctionStmt() != nil:
			add("review", "procedural_sql", "Review procedural and dynamic SQL separately")
		case node.GetCopyStmt().GetIsProgram():
			add("high", "copy_program", "COPY PROGRAM invokes an external command")
		case node.GetUpdateStmt() != nil || node.GetDeleteStmt() != nil || node.GetMergeStmt() != nil:
			add("review", "data_change", "Review affected rows and recovery strategy")
		}
	}

	return findings
}

func MigrationRisks(ctx context.Context, cfg *config.Migration, opts PlanOptions) ([]RiskReport, error) {
	if !validMigrationComponent(opts.Schema) || opts.VersionOnly || opts.From != "" && opts.Exclude != "" {
		return nil, errors.New("risk requires a schema and at most one of from or exclude")
	}

	plans, err := PlanMigrations(ctx, cfg, opts)
	if err != nil {
		return nil, err
	}

	return assessPlans(ctx, cfg.Folder, opts.Schema, plans)
}

func assessPlans(ctx context.Context, folder, schema string, plans []MigrationPlan) (reports []RiskReport, err error) {
	dir, err := config.OpenSchemaRoot(folder, schema)
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, dir.Close()) }()

	invalid, err := ValidateMigrations(folder, []string{schema})
	if err != nil {
		return nil, err
	}

	common := make([]RiskFinding, 0, len(invalid))
	for _, item := range invalid {
		common = append(common, RiskFinding{File: item.File, Severity: "high", Code: item.Code, Message: item.Message})
	}

	cache := make(map[string][]RiskFinding)
	reports = make([]RiskReport, 0, len(plans))
	for _, plan := range plans {
		row := RiskReport{Plan: plan, Findings: slices.Clone(common)}
		for _, file := range plan.Files {
			if err := ctx.Err(); err != nil {
				return nil, err
			}

			findings, ok := cache[file]
			if !ok {
				data, err := readSQL(dir, file)
				if err != nil {
					return nil, err
				}

				stmts, code := parseSQL(data)
				findings = statementRisks(file, stmts)
				if code != "" {
					findings = append(findings, RiskFinding{File: file, Severity: "high", Code: code, Message: "Pending migration has no valid SQL to analyze"})
				}

				cache[file] = findings
			}

			row.Findings = append(row.Findings, findings...)
		}

		row.Blocked = plan.Error != "" || plan.Status == "dirty" || plan.Status == "missing_local_version" || slices.ContainsFunc(row.Findings, func(f RiskFinding) bool {
			return f.Severity == "high"
		})
		reports = append(reports, row)
	}

	return reports, nil
}
