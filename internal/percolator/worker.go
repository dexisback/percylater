package percolator

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"
)

const maxConflictOnlyPasses = 32

// ProcessReport summarizes one or more observer scan-and-execute passes.
type ProcessReport struct {
	Discovered int
	Processed  int
	Skipped    int
	Conflicts  int
	Failed     int
}

type pendingTask struct {
	Spec     ObserverSpec
	RowKey   string
	Column   string
	NotifyTS uint64
	Chain    []string
}

type taskOutcome uint8

const (
	outcomeProcessed taskOutcome = iota + 1
	outcomeSkippedAcked
	outcomeConflict
	outcomeFailed
)

// ProcessPendingOnce scans storage once for pending notifications and executes each
// task in its own Percolator transaction.
func (c *Client) ProcessPendingOnce(ctx context.Context) (ProcessReport, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return ProcessReport{}, err
	}

	if err := c.recoverWatchedLocks(); err != nil {
		return ProcessReport{}, err
	}

	tasks, err := c.discoverPendingTasks()
	if err != nil {
		return ProcessReport{}, err
	}

	report := ProcessReport{Discovered: len(tasks)}
	if len(tasks) == 0 {
		return report, nil
	}

	workers := c.config.ObserverWorkers
	if workers <= 1 || len(tasks) == 1 {
		var errs []error
		for _, task := range tasks {
			if ctx.Err() != nil {
				errs = append(errs, ctx.Err())
				break
			}
			outcome, err := c.executeTask(ctx, task)
			recordOutcome(&report, &errs, outcome, err)
		}
		return report, errors.Join(errs...)
	}

	if workers > len(tasks) {
		workers = len(tasks)
	}

	taskCh := make(chan pendingTask)
	var (
		mu   sync.Mutex
		errs []error
		wg   sync.WaitGroup
	)

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for task := range taskCh {
				outcome, err := c.executeTask(ctx, task)
				mu.Lock()
				recordOutcome(&report, &errs, outcome, err)
				mu.Unlock()
			}
		}()
	}

	for _, task := range tasks {
		if ctx.Err() != nil {
			mu.Lock()
			errs = append(errs, ctx.Err())
			mu.Unlock()
			break
		}
		taskCh <- task
	}
	close(taskCh)
	wg.Wait()

	return report, errors.Join(errs...)
}

// RunUntilIdle repeatedly runs ProcessPendingOnce until no pending notifications remain
// or no further progress can be made (e.g. persistent handler failures).
func (c *Client) RunUntilIdle(ctx context.Context) (ProcessReport, error) {
	if ctx == nil {
		ctx = context.Background()
	}

	var total ProcessReport
	conflictOnlyStreak := 0

	for {
		if err := ctx.Err(); err != nil {
			return total, err
		}

		pass, err := c.ProcessPendingOnce(ctx)
		total.Discovered += pass.Discovered
		total.Processed += pass.Processed
		total.Skipped += pass.Skipped
		total.Conflicts += pass.Conflicts
		total.Failed += pass.Failed

		if pass.Discovered == 0 {
			return total, err
		}

		if pass.Processed == 0 && pass.Skipped == 0 {
			if pass.Conflicts == 0 {
				return total, err
			}
			conflictOnlyStreak++
			if conflictOnlyStreak >= maxConflictOnlyPasses {
				if err != nil {
					return total, err
				}
				return total, fmt.Errorf("aborted after %d conflict-only observer passes", maxConflictOnlyPasses)
			}
		} else {
			conflictOnlyStreak = 0
		}
	}
}

// StartWorkers launches a background scanner loop that processes pending notifications
// when signaled or every ObserverPollInterval. Calling the returned function or Close()
// stops the worker loop and waits for it to exit.
func (c *Client) StartWorkers(ctx context.Context) func() {
	if ctx == nil {
		ctx = context.Background()
	}

	c.workerMu.Lock()
	if c.workerStop != nil {
		c.workerStop()
		c.workerMu.Unlock()
		c.workerWG.Wait()
		c.workerMu.Lock()
	}

	runCtx, cancel := context.WithCancel(ctx)
	c.workerStop = cancel
	c.workerWG.Add(1)
	c.workerMu.Unlock()

	pollInterval := c.config.ObserverPollInterval
	if pollInterval <= 0 {
		pollInterval = 50 * time.Millisecond
	}

	go func() {
		defer c.workerWG.Done()
		ticker := time.NewTicker(pollInterval)
		defer ticker.Stop()

		for {
			_, _ = c.RunUntilIdle(runCtx)

			select {
			case <-runCtx.Done():
				return
			case <-c.notifyWake:
			case <-ticker.C:
			}
		}
	}()

	return c.stopWorkers
}

func (c *Client) stopWorkers() {
	c.workerMu.Lock()
	stop := c.workerStop
	c.workerStop = nil
	c.workerMu.Unlock()

	if stop != nil {
		stop()
		c.workerWG.Wait()
	}
}

func recordOutcome(report *ProcessReport, errs *[]error, outcome taskOutcome, err error) {
	switch outcome {
	case outcomeProcessed:
		report.Processed++
	case outcomeSkippedAcked:
		report.Skipped++
	case outcomeConflict:
		report.Conflicts++
	case outcomeFailed:
		report.Failed++
		if err != nil {
			*errs = append(*errs, err)
		}
	}
}

// recoverWatchedLocks rolls forward or cleans up locks left behind by crashed transactions
// on watched columns or observer ack cells without blocking on unresolved active locks.
func (c *Client) recoverWatchedLocks() error {
	if len(c.Observers()) == 0 {
		return nil
	}

	locks := c.store.ScanColumnPrefix(lockPrefix)
	for _, lockCell := range locks {
		logicalCol := strings.TrimPrefix(lockCell.Column, lockPrefix)
		if obsID, _, isAck := parseAckColumn(logicalCol); isAck {
			if _, ok := c.observerByID(obsID); ok {
				if err := c.tryResolveCellLock(lockCell.RowKey, logicalCol); err != nil {
					return err
				}
			}
			continue
		}

		if len(c.matchingObservers(lockCell.RowKey, logicalCol, nil)) == 0 {
			continue
		}
		if err := c.tryResolveCellLock(lockCell.RowKey, logicalCol); err != nil {
			return err
		}
	}
	return nil
}

func (c *Client) discoverPendingTasks() ([]pendingTask, error) {
	cells := c.store.ScanColumnPrefix(notifyPrefix)
	if len(cells) == 0 {
		return nil, nil
	}

	var tasks []pendingTask
	for _, cell := range cells {
		obsID, watchedCol, ok := parseNotifyColumn(cell.Column)
		if !ok {
			continue
		}

		spec, registered := c.observerByID(obsID)
		if !registered {
			continue
		}

		meta, err := decodeNotificationMeta(cell.Value)
		if err != nil {
			return nil, fmt.Errorf("decode notification %s/%s: %w", cell.RowKey, cell.Column, err)
		}

		tasks = append(tasks, pendingTask{
			Spec:     spec,
			RowKey:   cell.RowKey,
			Column:   watchedCol,
			NotifyTS: cell.Timestamp,
			Chain:    meta.Chain,
		})
	}
	return tasks, nil
}

func (c *Client) executeTask(ctx context.Context, task pendingTask) (taskOutcome, error) {
	if err := ctx.Err(); err != nil {
		return outcomeFailed, err
	}

	nextChain := append(append([]string(nil), task.Chain...), task.Spec.ID)
	tx := c.beginObserverTx(nextChain)

	ackBytes, ackExists, err := tx.Read(task.RowKey, ackColumn(task.Spec.ID, task.Column))
	if err != nil {
		if errors.Is(err, errTxConflict) {
			return outcomeConflict, err
		}
		return outcomeFailed, err
	}

	if ackExists {
		state, err := decodeAckState(ackBytes)
		if err != nil {
			return outcomeFailed, err
		}
		if task.NotifyTS <= state.ProcessedUpTo {
			if stale := c.acknowledgedNotifyRefs(task.Spec.ID, task.RowKey, task.Column, state.ProcessedUpTo); len(stale) > 0 {
				_ = c.store.DeleteVersions(task.RowKey, stale)
			}
			return outcomeSkippedAcked, nil
		}
	}

	note := Notification{
		ObserverID: task.Spec.ID,
		RowKey:     task.RowKey,
		Column:     task.Column,
		CommitTS:   task.NotifyTS,
	}

	if err := task.Spec.Handler(tx, note); err != nil {
		return outcomeFailed, err
	}

	if err := ctx.Err(); err != nil {
		return outcomeFailed, err
	}

	newAck, err := (ackState{ProcessedUpTo: tx.startTS}).encode()
	if err != nil {
		return outcomeFailed, err
	}
	tx.setAck(task.Spec.ID, task.RowKey, task.Column, newAck)

	if err := tx.Commit(); err != nil {
		if errors.Is(err, errTxConflict) {
			return outcomeConflict, err
		}
		return outcomeFailed, err
	}

	return outcomeProcessed, nil
}
