package backup

import (
	"context"
	"database/sql"
	"fmt"
	"regexp"
	"sort"
	"strings"
	"time"

	dbv1 "github.com/caiflower/common-tools/db/v1"
	"github.com/caiflower/common-tools/pkg/logger"
	"github.com/caiflower/dagflow/taskx/dao/sqld"
	"github.com/caiflower/dagflow/taskx/types"
	"github.com/uptrace/bun/dialect"
)

const (
	DefaultPartitionRetentionDays = 30
	DefaultPartitionPreCreateDays = 7

	partitionDateLayout = "20060102"
	mysqlDateTimeLayout = "2006-01-02 15:04:05"
)

var validSQLIdent = regexp.MustCompile(`^[a-zA-Z0-9_]+$`)

// PartitionInfo describes an existing MySQL table partition from information_schema.PARTITIONS.
type PartitionInfo struct {
	Name        string
	Description string
	Bound       time.Time
	HasBound    bool
}

// PartitionSpec defines a daily RANGE COLUMNS(archive_time) partition.
type PartitionSpec struct {
	Name  string
	Bound time.Time
}

// ArchivePartitionManager manages daily RANGE COLUMNS(archive_time) partitions
// (auto-creating future partitions and auto-dropping expired partitions) on MySQL archive tables.
// On non-MySQL dialects (e.g. SQLite), all maintenance calls are safe no-ops.
type ArchivePartitionManager struct {
	DBClient dbv1.DB
	Tables   *sqld.TableConfig
}

// NewArchivePartitionManager creates a partition manager for the configured archive tables.
func NewArchivePartitionManager(client dbv1.DB, tables *sqld.TableConfig) *ArchivePartitionManager {
	return &ArchivePartitionManager{
		DBClient: client,
		Tables:   tables.Normalize(),
	}
}

// MaintainPartitions ensures archive tables are partitioned, pre-creates future daily partitions,
// and drops expired partitions older than retentionDays.
func (m *ArchivePartitionManager) MaintainPartitions(ctx context.Context, cfg types.BackupConfig, now time.Time) error {
	if !cfg.PartitionEnabled || m == nil || m.DBClient == nil || m.DBClient.GetDB() == nil {
		return nil
	}
	if m.DBClient.GetDB().Dialect().Name() != dialect.MySQL {
		return nil
	}

	preCreateDays := cfg.PartitionPreCreateDays
	if preCreateDays <= 0 {
		preCreateDays = DefaultPartitionPreCreateDays
	}
	retentionDays := cfg.PartitionRetentionDays

	tables := m.Tables.Normalize()
	archiveTables := []string{tables.TaskBak, tables.SubtaskBak, tables.TaskEdgeArchive}
	nowUTC := now.UTC()

	for _, tbl := range archiveTables {
		if err := m.maintainTable(ctx, tbl, nowUTC, preCreateDays, retentionDays); err != nil {
			return fmt.Errorf("maintain partitions for %s: %w", tbl, err)
		}
	}
	return nil
}

func (m *ArchivePartitionManager) maintainTable(ctx context.Context, tableName string, nowUTC time.Time, preCreateDays, retentionDays int) error {
	if !validSQLIdent.MatchString(tableName) {
		return fmt.Errorf("invalid archive table name %q", tableName)
	}

	parts, tableExists, err := m.listPartitions(ctx, tableName)
	if err != nil {
		return err
	}
	if !tableExists {
		return nil
	}

	desired := buildDailyPartitionSpecs(nowUTC, preCreateDays)

	if len(parts) == 0 {
		ddl := buildInitPartitionSQL(tableName, desired)
		if _, err := m.DBClient.GetDB().ExecContext(ctx, ddl); err != nil {
			if !isIgnorablePartitionErr(err) {
				return fmt.Errorf("init partitions: %w", err)
			}
		} else {
			logger.Infof("[ArchivePartitionManager] initialized %d daily partitions on %s", len(desired), tableName)
		}
		return nil
	}

	toAdd := planPartitionsToAdd(parts, desired)
	if len(toAdd) > 0 {
		ddl := buildAddPartitionsSQL(tableName, toAdd)
		if _, err := m.DBClient.GetDB().ExecContext(ctx, ddl); err != nil {
			if !isIgnorablePartitionErr(err) {
				return fmt.Errorf("add partitions: %w", err)
			}
		} else {
			logger.Infof("[ArchivePartitionManager] added %d partitions on %s (up to %s)", len(toAdd), tableName, toAdd[len(toAdd)-1].Name)
		}
		// Refresh partition list before evaluating drops so newly added partitions count toward remaining partitions.
		parts, _, err = m.listPartitions(ctx, tableName)
		if err != nil {
			return err
		}
	}

	if retentionDays > 0 {
		toDrop := planPartitionsToDrop(parts, nowUTC, retentionDays)
		if len(toDrop) > 0 {
			ddl := buildDropPartitionsSQL(tableName, toDrop)
			if _, err := m.DBClient.GetDB().ExecContext(ctx, ddl); err != nil {
				if !isIgnorablePartitionErr(err) {
					return fmt.Errorf("drop partitions %v: %w", toDrop, err)
				}
			} else {
				logger.Infof("[ArchivePartitionManager] dropped %d expired partitions on %s: %v", len(toDrop), tableName, toDrop)
			}
		}
	}

	return nil
}

func (m *ArchivePartitionManager) listPartitions(ctx context.Context, tableName string) ([]PartitionInfo, bool, error) {
	const q = `
SELECT PARTITION_NAME, PARTITION_DESCRIPTION
FROM information_schema.PARTITIONS
WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ?
ORDER BY PARTITION_ORDINAL_POSITION ASC`

	rows, err := m.DBClient.GetDB().QueryContext(ctx, q, tableName)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()

	var (
		parts       []PartitionInfo
		tableExists bool
	)
	for rows.Next() {
		tableExists = true
		var name, desc sql.NullString
		if err := rows.Scan(&name, &desc); err != nil {
			return nil, false, err
		}
		if !name.Valid || name.String == "" {
			continue
		}
		bound, ok := parsePartitionBound(desc.String)
		parts = append(parts, PartitionInfo{
			Name:        name.String,
			Description: desc.String,
			Bound:       bound,
			HasBound:    ok,
		})
	}
	if err := rows.Err(); err != nil {
		return nil, false, err
	}
	return parts, tableExists, nil
}

// dailyPartitionName formats a UTC date as pYYYYMMDD.
func dailyPartitionName(dayUTC time.Time) string {
	return "p" + dayUTC.UTC().Format(partitionDateLayout)
}

// buildDailyPartitionSpecs returns daily partition specs covering [today, today+preCreateDays] in UTC.
func buildDailyPartitionSpecs(nowUTC time.Time, preCreateDays int) []PartitionSpec {
	today := truncateToUTCDay(nowUTC)
	specs := make([]PartitionSpec, 0, preCreateDays+1)
	for i := 0; i <= preCreateDays; i++ {
		day := today.AddDate(0, 0, i)
		specs = append(specs, PartitionSpec{
			Name:  dailyPartitionName(day),
			Bound: day.AddDate(0, 0, 1),
		})
	}
	return specs
}

// planPartitionsToAdd selects desired partitions that do not exist yet and whose upper bound
// is strictly greater than the current maximum partition bound (MySQL RANGE invariant).
func planPartitionsToAdd(existing []PartitionInfo, desired []PartitionSpec) []PartitionSpec {
	existingNames := make(map[string]struct{}, len(existing))
	var maxBound time.Time
	hasMax := false
	for _, p := range existing {
		existingNames[p.Name] = struct{}{}
		if strings.EqualFold(strings.TrimSpace(p.Description), "MAXVALUE") {
			return nil
		}
		if p.HasBound && (!hasMax || p.Bound.After(maxBound)) {
			maxBound = p.Bound
			hasMax = true
		}
	}

	var toAdd []PartitionSpec
	for _, spec := range desired {
		if _, exists := existingNames[spec.Name]; exists {
			continue
		}
		if hasMax && !spec.Bound.After(maxBound) {
			continue
		}
		toAdd = append(toAdd, spec)
	}
	sort.Slice(toAdd, func(i, j int) bool { return toAdd[i].Bound.Before(toAdd[j].Bound) })
	return toAdd
}

// planPartitionsToDrop returns partition names whose upper bound is <= todayUTC - retentionDays,
// always preserving at least one partition so MySQL never rejects the DROP PARTITION statement.
func planPartitionsToDrop(existing []PartitionInfo, nowUTC time.Time, retentionDays int) []string {
	if retentionDays <= 0 || len(existing) <= 1 {
		return nil
	}
	cutoff := truncateToUTCDay(nowUTC).AddDate(0, 0, -retentionDays)

	var candidates []PartitionInfo
	for _, p := range existing {
		if !p.HasBound {
			continue
		}
		if !p.Bound.After(cutoff) {
			candidates = append(candidates, p)
		}
	}
	if len(candidates) == 0 {
		return nil
	}
	sort.Slice(candidates, func(i, j int) bool { return candidates[i].Bound.Before(candidates[j].Bound) })

	maxDroppable := len(existing) - 1
	if len(candidates) > maxDroppable {
		candidates = candidates[:maxDroppable]
	}

	names := make([]string, len(candidates))
	for i, c := range candidates {
		names[i] = c.Name
	}
	return names
}

func buildInitPartitionSQL(tableName string, specs []PartitionSpec) string {
	defs := make([]string, len(specs))
	for i, s := range specs {
		defs[i] = fmt.Sprintf("PARTITION `%s` VALUES LESS THAN ('%s')", s.Name, s.Bound.UTC().Format(mysqlDateTimeLayout))
	}
	return fmt.Sprintf(
		"ALTER TABLE `%s` PARTITION BY RANGE COLUMNS (`archive_time`) (%s)",
		tableName,
		strings.Join(defs, ", "),
	)
}

func buildAddPartitionsSQL(tableName string, specs []PartitionSpec) string {
	defs := make([]string, len(specs))
	for i, s := range specs {
		defs[i] = fmt.Sprintf("PARTITION `%s` VALUES LESS THAN ('%s')", s.Name, s.Bound.UTC().Format(mysqlDateTimeLayout))
	}
	return fmt.Sprintf("ALTER TABLE `%s` ADD PARTITION (%s)", tableName, strings.Join(defs, ", "))
}

func buildDropPartitionsSQL(tableName string, names []string) string {
	quoted := make([]string, len(names))
	for i, n := range names {
		quoted[i] = "`" + n + "`"
	}
	return fmt.Sprintf("ALTER TABLE `%s` DROP PARTITION %s", tableName, strings.Join(quoted, ", "))
}

func parsePartitionBound(desc string) (time.Time, bool) {
	cleaned := strings.TrimSpace(desc)
	cleaned = strings.Trim(cleaned, "'\"")
	if cleaned == "" || strings.EqualFold(cleaned, "MAXVALUE") {
		return time.Time{}, false
	}
	t, err := time.ParseInLocation(mysqlDateTimeLayout, cleaned, time.UTC)
	if err != nil {
		return time.Time{}, false
	}
	return t, true
}

func truncateToUTCDay(t time.Time) time.Time {
	u := t.UTC()
	return time.Date(u.Year(), u.Month(), u.Day(), 0, 0, 0, 0, time.UTC)
}

// isIgnorablePartitionErr treats concurrent DDL races across cluster nodes as idempotent no-ops:
//   - Error 1517: Duplicate partition name
//   - Error 1507: Error in list of partitions to DROP (already dropped)
//   - Error 1493: VALUES LESS THAN value must be strictly increasing (already added)
func isIgnorablePartitionErr(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return strings.Contains(msg, "Error 1517") ||
		strings.Contains(msg, "Error 1507") ||
		strings.Contains(msg, "Error 1493")
}
