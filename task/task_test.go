package task

import (
	"context"
	"errors"
	"testing"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/donnyhardyanto/dxlib/configuration"
	"github.com/donnyhardyanto/dxlib/utils"
)

// withTasksConfiguration installs a "tasks" configuration for the test and
// removes it afterwards.
func withTasksConfiguration(t *testing.T, data utils.JSON) {
	t.Helper()
	if configuration.Manager.Configurations == nil {
		configuration.Manager.Configurations = map[string]*configuration.DXConfiguration{}
	}
	old, had := configuration.Manager.Configurations["tasks"]
	configuration.Manager.Configurations["tasks"] = &configuration.DXConfiguration{NameId: "tasks", Data: &data}
	t.Cleanup(func() {
		if had {
			configuration.Manager.Configurations["tasks"] = old
		} else {
			delete(configuration.Manager.Configurations, "tasks")
		}
	})
}

func newTestManager(t *testing.T) *DXTaskManager {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	return &DXTaskManager{Context: ctx, Cancel: cancel, Tasks: map[string]*DXTask{}}
}

// A task whose OnExecute succeeded logged err.Error() on its nil error and
// panicked, for "once" and for every iteration of "always" (BUG-070).
func TestATaskThatSucceedsDoesNotPanic(t *testing.T) {
	for _, startAt := range []string{"once", "always"} {
		t.Run(startAt, func(t *testing.T) {
			withTasksConfiguration(t, utils.JSON{"job": utils.JSON{"start_at": startAt, "after_delay_sec": float64(0)}})
			am := newTestManager(t)
			runs := 0
			_, _ = am.NewTask("job", startAt, 0, func(task *DXTask) error {
				runs++
				if runs >= 3 {
					return errors.New("enough")
				}
				return nil
			})
			group, groupContext := errgroup.WithContext(context.Background())
			if err := am.StartAll(group, groupContext); err != nil {
				t.Fatalf("StartAll: %v", err)
			}
			done := make(chan error, 1)
			go func() { done <- am.StopAll() }()
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Fatal("StopAll still waits 5s later")
			}
			if runs == 0 {
				t.Fatal("OnExecute never ran")
			}
		})
	}
}

// StopAll called ErrorGroupContext.Done(), which cancels nothing, and then
// waited for the whole error group: with any other member of the group still
// running (an API server, in DXApp.Stop) it never returned. A task that was
// sleeping its after_delay_sec slept on through a cancel, and a shutdown that
// came before the task's goroutine had set RuntimeIsActive (read and written
// without a lock) skipped Cancel (BUG-071).
func TestStopAllStopsItsTasksWhileTheGroupHasOtherMembers(t *testing.T) {
	withTasksConfiguration(t, utils.JSON{"job": utils.JSON{"start_at": "always", "after_delay_sec": float64(3600)}})
	am := newTestManager(t)
	_, _ = am.NewTask("job", "always", 3600, func(task *DXTask) error { return nil })

	group, groupContext := errgroup.WithContext(context.Background())
	otherMember := make(chan struct{})
	group.Go(func() error { <-otherMember; return nil })
	defer func() { close(otherMember); _ = group.Wait() }()

	if err := am.StartAll(group, groupContext); err != nil {
		t.Fatalf("StartAll: %v", err)
	}
	done := make(chan error, 1)
	go func() { done <- am.StopAll() }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("StopAll: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("StopAll still waits 5s later: the task was not stopped, or StopAll waits for the whole group")
	}
	if am.Tasks["job"].IsActive() {
		t.Fatal("the task still reports itself active after StopAll returned")
	}
}

// StopAll returns the error a task ended with.
func TestStopAllReturnsTheErrorATaskEndedWith(t *testing.T) {
	withTasksConfiguration(t, utils.JSON{"job": utils.JSON{"start_at": "once"}})
	am := newTestManager(t)
	_, _ = am.NewTask("job", "once", 0, func(task *DXTask) error { return errors.New("job failed") })
	group, groupContext := errgroup.WithContext(context.Background())
	if err := am.StartAll(group, groupContext); err != nil {
		t.Fatalf("StartAll: %v", err)
	}
	err := am.StopAll()
	if err == nil || err.Error() != "job failed" {
		t.Fatalf("StopAll: got %v, want the task's error", err)
	}
}

// A task whose configuration names no after_delay_sec failed ApplyConfigurations
// with GetNumber's "not found" error, so StartAll refused to start any task
// (BUG-072). It keeps the delay NewTask was given.
func TestApplyConfigurationsKeepsTheDelayWhenTheConfigurationNamesNone(t *testing.T) {
	withTasksConfiguration(t, utils.JSON{"job": utils.JSON{"start_at": "once"}})
	am := newTestManager(t)
	job, _ := am.NewTask("job", "none", 7, func(task *DXTask) error { return nil })
	if err := job.ApplyConfigurations(); err != nil {
		t.Fatalf("ApplyConfigurations: %v", err)
	}
	if job.StartAt != "once" || job.AfterDelaySec != 7 {
		t.Fatalf("got start_at %q, after_delay_sec %d; want once, 7", job.StartAt, job.AfterDelaySec)
	}
}

// A value that is there but not a whole number of seconds is still refused.
func TestApplyConfigurationsRefusesABadDelay(t *testing.T) {
	withTasksConfiguration(t, utils.JSON{"job": utils.JSON{"after_delay_sec": "soon"}})
	am := newTestManager(t)
	job, _ := am.NewTask("job", "none", 7, func(task *DXTask) error { return nil })
	if err := job.ApplyConfigurations(); err == nil {
		t.Fatal("ApplyConfigurations accepted after_delay_sec \"soon\"")
	}
}
