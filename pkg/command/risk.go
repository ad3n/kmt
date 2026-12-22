package command

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"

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
		inspectStatement(stmt.Stmt, add)
	}

	return findings
}

func inspectStatement(node *pg.Node, add func(string, string, string)) {
	if node == nil {
		return
	}

	var with *pg.WithClause
	switch {
	case node.GetSelectStmt() != nil:
		with = node.GetSelectStmt().WithClause
	case node.GetInsertStmt() != nil:
		with = node.GetInsertStmt().WithClause
	case node.GetDeleteStmt() != nil:
		with = node.GetDeleteStmt().WithClause
	case node.GetUpdateStmt() != nil:
		with = node.GetUpdateStmt().WithClause
	case node.GetMergeStmt() != nil:
		with = node.GetMergeStmt().WithClause
	}

	for _, cte := range with.GetCtes() {
		inspectStatement(cte.GetCommonTableExpr().GetCtequery(), add)
	}

	msg := node.ProtoReflect()
	kind := string(msg.WhichOneof(msg.Descriptor().Oneofs().Get(0)).Name())

	switch {
	case strings.HasPrefix(kind, "drop"):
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
	case node.GetUpdateStmt() != nil || node.GetDeleteStmt() != nil:
		add("review", "data_change", "Review affected rows and recovery strategy")
	case node.GetMergeStmt() != nil:
		for _, clause := range node.GetMergeStmt().MergeWhenClauses {
			if clause.GetMergeWhenClause().GetCommandType() == pg.CmdType_CMD_DELETE {
				add("high", "merge_delete", "MERGE can delete matching rows")

				return
			}
		}

		add("review", "data_change", "Review affected rows and recovery strategy")
	case node.GetExplainStmt() != nil:
		inspectStatement(node.GetExplainStmt().Query, add)
	case node.GetPrepareStmt() != nil:
		inspectStatement(node.GetPrepareStmt().Query, add)
	case node.GetCreateTableAsStmt() != nil:
		inspectStatement(node.GetCreateTableAsStmt().Query, add)
	case node.GetSelectStmt() != nil, node.GetInsertStmt() != nil, node.GetCreateStmt() != nil, node.GetTransactionStmt() != nil:
		return
	default:
		add("unknown", "unclassified", "Review this statement manually")
	}
}

func MigrationRisks(ctx context.Context, cfg *config.Migration, opts PlanOptions) ([]RiskReport, error) {
	return CheckMigrationRisks(ctx, cfg, opts, false)
}

func CheckMigrationRisks(ctx context.Context, cfg *config.Migration, opts PlanOptions, strict bool) ([]RiskReport, error) {
	return migrationRisks(ctx, cfg, opts, strict, readMigrationState)
}

func migrationRisks(ctx context.Context, cfg *config.Migration, opts PlanOptions, strict bool, read migrationStateReader) (reports []RiskReport, err error) {
	if !validMigrationComponent(opts.Schema) || opts.VersionOnly || opts.From != "" && opts.Exclude != "" {
		return nil, errors.New("risk requires a schema and at most one of from or exclude")
	}

	if opts.Exclude != "" && cfg.Connections[opts.Exclude] == nil {
		return nil, fmt.Errorf("unknown excluded connection %q", opts.Exclude)
	}

	dir, err := config.OpenSchemaRoot(cfg.Folder, opts.Schema)
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, dir.Close()) }()

	initial, err := dir.Stat(".")
	if err != nil {
		return nil, err
	}

	files, err := config.ScanMigrationRoot(dir)
	if err != nil {
		return nil, err
	}

	snapshot := map[string]os.FileInfo{".": initial}
	for _, file := range files {
		if err := ctx.Err(); err != nil {
			return nil, err
		}

		info, err := dir.Lstat(file.Name)
		if err != nil {
			return nil, err
		}

		snapshot[file.Name] = info
	}

	plans, err := planMigrations(ctx, cfg, opts, read, func(string, string) ([]migrationStep, error) {
		return stepsForMigrationFiles(opts.Schema, files)
	})
	if err != nil {
		return nil, err
	}

	invalid := validateMigrationFiles(opts.Schema, files)
	reports, err = assessPlans(ctx, dir, invalid, plans, strict)
	if err != nil {
		return nil, err
	}

	current, err := config.OpenSchemaRoot(cfg.Folder, opts.Schema)
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, current.Close()) }()

	for name, before := range snapshot {
		after, err := current.Lstat(name)
		if err != nil {
			return nil, err
		}

		if !os.SameFile(before, after) || before.Size() != after.Size() || !before.ModTime().Equal(after.ModTime()) || before.Mode() != after.Mode() {
			return nil, fmt.Errorf("migration snapshot changed during risk assessment: %q", name)
		}
	}

	return reports, ctx.Err()
}

func assessPlans(ctx context.Context, dir *os.Root, invalid []ValidationFinding, plans []MigrationPlan, strict bool) (reports []RiskReport, err error) {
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

				stmts, code, err := parseSQL(ctx, data, false)
				if err != nil {
					return nil, err
				}

				findings = statementRisks(file, stmts)
				if code != "" {
					findings = append(findings, RiskFinding{File: file, Severity: "high", Code: code, Message: "Pending migration has no valid SQL to analyze"})
				}

				cache[file] = findings
			}

			row.Findings = append(row.Findings, findings...)
		}

		row.Blocked = plan.Error != "" || plan.Status == "dirty" || plan.Status == "missing_local_version" || slices.ContainsFunc(row.Findings, func(f RiskFinding) bool {
			return strict || f.Severity == "high"
		})
		reports = append(reports, row)
	}

	return reports, ctx.Err()
}
