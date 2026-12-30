package main

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

// The clock in this test is simulated, so the hours pass at once.
func TestOneAtATime(t *testing.T) {
	var log bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&log, nil)))
	defer slog.SetDefault(old)

	synctest.Test(t, func(t *testing.T) {
		const limit = time.Hour
		var runs []chan struct{} // one for each run that started; closing it ends the run
		job := oneAtATime(limit, func() {
			end := make(chan struct{})
			runs = append(runs, end)
			<-end
		})
		// tick waits, calls the job and checks how many runs have started so far.
		tick := func(wait time.Duration, want int, logged string) {
			t.Helper()
			time.Sleep(wait)
			log.Reset()
			go job()
			synctest.Wait()
			if len(runs) != want {
				t.Fatalf("%d runs started, want %d", len(runs), want)
			}
			if got := log.String(); !strings.Contains(got, logged) || logged == "" && got != "" {
				t.Errorf("log = %q, want %q", got, logged)
			}
		}
		end := func(run int) {
			close(runs[run-1])
			synctest.Wait()
		}
		const skipped, beside = "skipped this scheduled run", "starting a run beside the previous one"

		tick(0, 1, "")
		tick(limit-time.Second, 1, skipped)
		tick(999*time.Millisecond, 2, beside) // a tick at the limit may come a little early
		tick(time.Minute, 2, skipped)
		end(1)
		tick(time.Minute, 2, skipped) // run 2 still counts after run 1 ends
		tick(limit, 3, beside)
		end(3)
		tick(time.Minute, 4, "") // run 2 is still stuck, but no longer counts
		end(2)
		tick(time.Minute, 4, skipped)
		end(4)
		tick(time.Minute, 5, "")
		end(5)
	})
}
