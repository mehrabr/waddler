package main

import (
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/robfig/cron/v3"
	"github.com/spf13/cobra"

	"github.com/mehrabr/waddler/internal/config"
	"github.com/mehrabr/waddler/internal/engine"
	"github.com/mehrabr/waddler/internal/runner"
)

// version is overridden at link time: -ldflags "-X main.version=v1.2.3"
var version = "dev"

func main() {
	cleanUpOnSignal()
	root := &cobra.Command{
		Use:     "waddler",
		Short:   "Run a DuckDB pipeline from one YAML file",
		Version: version,
		// Cobra prints an error once, and after it how to use the command. By now the
		// command line is right, so the second part would only hide the error.
		PersistentPreRun: func(cmd *cobra.Command, _ []string) { cmd.SilenceUsage = true },
	}
	root.AddCommand(cmdRun(), cmdValidate(), cmdServe(), cmdSources())
	if err := root.Execute(); err != nil {
		os.Exit(1)
	}
}

// cleanUpOnSignal removes what DuckDB wrote to disk when waddler is stopped with
// Ctrl+C or kill, and then lets the signal end the process.
func cleanUpOnSignal() {
	stop := make(chan os.Signal, 1)
	for _, s := range []os.Signal{os.Interrupt, syscall.SIGTERM, syscall.SIGHUP} {
		if !signal.Ignored(s) { // as under nohup
			signal.Notify(stop, s)
		}
	}
	go func() {
		s := <-stop
		signal.Reset() // a second Ctrl+C does not wait
		engine.RemoveSpillFolders()
		if self, err := os.FindProcess(os.Getpid()); err != nil || self.Signal(s) != nil {
			os.Exit(1) // Windows cannot send itself a signal
		}
	}()
}

func cmdRun() *cobra.Command {
	return &cobra.Command{
		Use:   "run [pipeline.yml]",
		Short: "Execute a pipeline",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			p, err := config.Load(args[0])
			if err != nil {
				return fmt.Errorf("❌ %w", err)
			}
			result, err := runner.Run(p)
			if err != nil {
				return fmt.Errorf("❌ pipeline failed: %w", err)
			}
			fmt.Printf("\n✅ %s\n", result)
			return nil
		},
	}
}

func cmdValidate() *cobra.Command {
	return &cobra.Command{
		Use:   "validate [pipeline.yml]",
		Short: "Check a pipeline file for errors without running it",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if _, err := config.Load(args[0]); err != nil {
				return fmt.Errorf("❌ %w", err)
			}
			fmt.Println("✅ pipeline config is valid")
			return nil
		},
	}
}

func cmdServe() *cobra.Command {
	return &cobra.Command{
		Use:   "serve [pipeline.yml]",
		Short: "Run a pipeline on its configured schedule (blocks until Ctrl+C)",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			p, err := config.Load(args[0])
			if err != nil {
				return err
			}
			if !p.HasSchedule() {
				return fmt.Errorf("no 'schedule' field in pipeline — add e.g. schedule: \"0 6 * * *\"")
			}
			c := cron.New()
			if _, err := c.AddFunc(p.Schedule, oneAtATime(maxHold, func() {
				if _, err := runner.Run(p); err != nil {
					slog.Error("pipeline failed", "err", err)
				}
			})); err != nil {
				return fmt.Errorf("invalid cron expression %q: %w", p.Schedule, err)
			}
			c.Start()
			slog.Info("scheduler started", "schedule", p.Schedule, "pipeline", p.Name)
			fmt.Printf("⏰ Scheduler running — %s on %q. Press Ctrl+C to stop.\n", p.Name, p.Schedule)
			select {}
		},
	}
}

// maxHold is how long one run keeps later ones from starting. Without a limit, a
// run that never ends would stop the schedule for good.
const maxHold = time.Hour

// oneAtATime returns run without overlap: a call made while an earlier one is
// still going only logs. Two runs at once would share memory and the output file.
// An earlier run that has been going for limit no longer counts.
func oneAtATime(limit time.Duration, run func()) func() {
	var mu sync.Mutex
	var current *time.Time // when the newest run started; nil after it ends
	return func() {
		started := time.Now()
		mu.Lock()
		if current != nil {
			// Ticks come a little early or late, so compare whole seconds.
			running := started.Sub(*current).Round(time.Second)
			if running < limit {
				mu.Unlock()
				slog.Warn("skipped this scheduled run: the previous run is still going",
					"running_for", running)
				return
			}
			slog.Warn("starting a run beside the previous one, which is still going and may be stuck",
				"running_for", running)
		}
		current = &started
		mu.Unlock()
		defer func() {
			mu.Lock()
			if current == &started { // a newer run may have taken over
				current = nil
			}
			mu.Unlock()
		}()
		run()
	}
}

func cmdSources() *cobra.Command {
	return &cobra.Command{
		Use:   "sources",
		Short: "List supported source and output types",
		Run: func(cmd *cobra.Command, _ []string) {
			fmt.Println(`Sources:
  csv        — local CSV file (path required)
  json       — local JSON file (path required)
  parquet    — local Parquet file (path required)
  postgres   — PostgreSQL table (dsn + table required; dsn may use ${VAR})
  motherduck — MotherDuck cloud table (table required; MOTHERDUCK_TOKEN env or token: ${VAR})

Outputs:
  parquet    — local Parquet file (path required; optional compression)
  csv        — local CSV file (path required)
  motherduck — MotherDuck cloud table (table required; mode: replace|append)

Schedule field (optional):
  Standard cron expression, e.g. "0 6 * * *" (daily at 6am).
  Use with: waddler serve pipeline.yml`)
		},
	}
}

// Build:   CGO_ENABLED=1 go build -o waddler ./cmd/waddler
// Install: CGO_ENABLED=1 go install ./cmd/waddler
