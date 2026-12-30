package runner

import (
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/mehrabr/waddler/internal/config"
	"github.com/mehrabr/waddler/internal/engine"
	"github.com/mehrabr/waddler/internal/loader"
	"github.com/mehrabr/waddler/internal/source"
)

const resultTable = "_waddler_result"
const resultSQL = `SELECT * FROM "` + resultTable + `"`

type Result struct {
	Pipeline   string
	OutputPath string
	RowsOut    int64
	Duration   time.Duration
}

func (r *Result) String() string {
	return fmt.Sprintf("%s: %d rows → %s in %s",
		r.Pipeline, r.RowsOut, r.OutputPath,
		r.Duration.Round(time.Millisecond),
	)
}

func Run(p *config.Pipeline) (*Result, error) {
	start := time.Now()
	log := slog.Default()

	log.Info("starting pipeline", "name", p.Name)

	// Report simple mistakes before the slow part. Register and Write find them too.
	for _, s := range p.Sources {
		if err := source.Check(s); err != nil {
			return nil, fmt.Errorf("runner: %w", err)
		}
	}
	if err := loader.Check(p.Output); err != nil {
		return nil, fmt.Errorf("runner: output: %w", err)
	}

	eng, err := engine.New()
	if err != nil {
		return nil, fmt.Errorf("runner: open engine: %w", err)
	}
	defer eng.Close()

	var checks []func() error
	statements := []string{p.Transform}
	for _, a := range p.Validate {
		statements = append(statements, strings.ReplaceAll(a.SQL, "{transform}", resultSQL))
	}
	for _, s := range p.Sources {
		checks = append(checks, source.Watch(s))
		s.SQL = statements
		log.Info("registering source", "name", s.Name, "type", s.Type)
		s.ReadsAll = p.ReadsAll()
		if err := source.Register(eng, s); err != nil {
			return nil, fmt.Errorf("runner: %w", err)
		}
	}

	if err := eng.Refresh(); err != nil {
		return nil, fmt.Errorf("runner: %w", err)
	}
	log.Info("running transform")
	if err := eng.Materialize(resultTable, p.Transform); err != nil {
		return nil, fmt.Errorf(
			"runner: transform error: %w\n\nCheck your SQL in the 'transform' field", err,
		)
	}

	rowCount, err := eng.CountTable(resultTable)
	if err != nil {
		return nil, fmt.Errorf("runner: count result: %w", err)
	}

	if len(p.Validate) > 0 {
		log.Info("running validation rules", "count", len(p.Validate))
		if err := runAssertions(eng, p); err != nil {
			return nil, fmt.Errorf("runner: validation failed: %w", err)
		}
		log.Info("all validation rules passed")
	}

	for _, unchanged := range append(checks, eng.Unchanged) {
		if err := unchanged(); err != nil {
			return nil, fmt.Errorf("runner: %w", err)
		}
	}

	outputPath, err := loader.Write(eng, p, resultSQL)
	if err != nil {
		return nil, fmt.Errorf("runner: output: %w", err)
	}

	result := &Result{
		Pipeline:   p.Name,
		OutputPath: outputPath,
		RowsOut:    rowCount,
		Duration:   time.Since(start),
	}
	log.Info("pipeline complete",
		"rows", rowCount, "output", outputPath,
		"duration", result.Duration.Round(time.Millisecond),
	)
	return result, nil
}

func runAssertions(eng *engine.Engine, p *config.Pipeline) error {
	var errs []string
	for i, a := range p.Validate {
		rule := fmt.Sprintf("%q", a.Name)
		if a.Name == "" {
			rule = fmt.Sprintf("rule #%d", i+1)
		}
		q := strings.ReplaceAll(a.SQL, "{transform}", resultSQL)
		n, err := eng.ScalarInt64(q)
		if err != nil {
			errs = append(errs, fmt.Sprintf("  ✗ %s: %v", rule, err))
			continue
		}
		if a.Expect != nil && n != *a.Expect {
			errs = append(errs, fmt.Sprintf("  ✗ %s: expected %d, got %d", rule, *a.Expect, n))
		}
		if a.ExpectMin != nil && n < *a.ExpectMin {
			errs = append(errs, fmt.Sprintf("  ✗ %s: expected >= %d, got %d", rule, *a.ExpectMin, n))
		}
		if a.ExpectMax != nil && n > *a.ExpectMax {
			errs = append(errs, fmt.Sprintf("  ✗ %s: expected <= %d, got %d", rule, *a.ExpectMax, n))
		}
	}
	if len(errs) > 0 {
		return fmt.Errorf("data quality checks failed:\n%s", strings.Join(errs, "\n"))
	}
	return nil
}
