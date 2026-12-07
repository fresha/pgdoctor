// Package pgversion implements a check for PostgreSQL version compliance and support status.
package pgversion

import (
	"context"
	_ "embed"
	"fmt"
	"strconv"
	"strings"

	"github.com/fresha/pgdoctor/check"
	"github.com/fresha/pgdoctor/db"
)

//go:embed query.sql
var querySQL string

//go:embed README.md
var readme string

type VersionQueries interface {
	PGVersion(context.Context) (db.PGVersionRow, error)
}

type Config struct {
	WarnBelowVersion string `yaml:"warn_below_version"`
	FailBelowVersion string `yaml:"fail_below_version"`
}

func DefaultConfig() Config {
	return Config{WarnBelowVersion: "15", FailBelowVersion: "14"}
}

func (c Config) Validate() error {
	warn, err := parseVersion(c.WarnBelowVersion)
	if err != nil {
		return fmt.Errorf("warn_below_version: %w", err)
	}
	fail, err := parseVersion(c.FailBelowVersion)
	if err != nil {
		return fmt.Errorf("fail_below_version: %w", err)
	}
	if warn.below(fail) {
		return fmt.Errorf("warn_below_version %s must not be lower than fail_below_version %s", c.WarnBelowVersion, c.FailBelowVersion)
	}
	return nil
}

type version struct {
	major, minor int
}

func parseVersion(s string) (version, error) {
	majorText, minorText, hasMinor := strings.Cut(s, ".")
	major, err := strconv.Atoi(majorText)
	if err != nil || major < 1 {
		return version{}, fmt.Errorf("%q is not a version such as 15 or 18.6", s)
	}
	if !hasMinor {
		return version{major: major}, nil
	}
	minor, err := strconv.Atoi(minorText)
	if err != nil || minor < 0 {
		return version{}, fmt.Errorf("%q is not a version such as 15 or 18.6", s)
	}
	return version{major: major, minor: minor}, nil
}

func (v version) below(other version) bool {
	return v.major < other.major || v.major == other.major && v.minor < other.minor
}

type checker struct {
	versioner VersionQueries
	cfg       Config
}

func Metadata() check.Metadata {
	return check.Metadata{
		Category:    check.CategoryConfigs,
		CheckID:     "pg-version",
		Name:        "PostgreSQL Version",
		Description: "Checks if PostgreSQL version is supported and up to date",
		Readme:      readme,
		SQL:         querySQL,
	}
}

func New(versioner VersionQueries, cfg Config) check.Checker {
	return &checker{
		versioner: versioner,
		cfg:       cfg,
	}
}

func (c *checker) Metadata() check.Metadata {
	return Metadata()
}

func (c *checker) Check(ctx context.Context) (*check.Report, error) {
	report := check.NewReport(Metadata())

	row, err := c.versioner.PGVersion(ctx)
	if err != nil {
		return nil, fmt.Errorf("running %s/%s: %w", check.CategoryConfigs, report.CheckID, err)
	}

	warn, err := parseVersion(c.cfg.WarnBelowVersion)
	if err != nil {
		return nil, fmt.Errorf("warn_below_version: %w", err)
	}
	fail, err := parseVersion(c.cfg.FailBelowVersion)
	if err != nil {
		return nil, fmt.Errorf("fail_below_version: %w", err)
	}

	running := version{major: int(row.Major), minor: int(row.Minor)}
	if !running.below(warn) {
		report.AddFinding(check.Finding{
			Name:     report.Name,
			ID:       report.CheckID,
			Severity: check.SeverityPass,
		})

		return report, nil
	}

	severity, threshold := check.SeverityWarn, c.cfg.WarnBelowVersion
	if running.below(fail) {
		severity, threshold = check.SeverityFail, c.cfg.FailBelowVersion
	}

	report.AddFinding(check.Finding{
		ID:       report.CheckID,
		Name:     report.Name,
		Severity: severity,
		Details: fmt.Sprintf("Running PostgreSQL %d.%d, which is below %s. Upgrade to PostgreSQL %s or later.",
			row.Major, row.Minor, threshold, c.cfg.WarnBelowVersion),
	})

	return report, nil
}
