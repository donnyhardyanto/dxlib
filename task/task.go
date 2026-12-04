package task

import (
	"context"
	"sync"
	"time"
	_ "time/tzdata"

	"golang.org/x/sync/errgroup"

	"github.com/donnyhardyanto/dxlib/configuration"
	"github.com/donnyhardyanto/dxlib/core"
	"github.com/donnyhardyanto/dxlib/errors"
	"github.com/donnyhardyanto/dxlib/log"
	"github.com/donnyhardyanto/dxlib/utils"
	"github.com/donnyhardyanto/dxlib/utils/json"
)

const DXTaskDefaultAfterDelaySec = 1

type DXTaskOnExecute func(task *DXTask) error

type DXTask struct {
	NameId        string
	StartAt       string
	AfterDelaySec int64
	OnExecute     DXTaskOnExecute
	Log           log.DXLog
	// RuntimeIsActive is true from StartAndWait until the task's goroutine has
	// ended. dxlib reads and writes it under runtimeMu; from elsewhere use
	// IsActive.
	RuntimeIsActive bool
	runtimeMu       sync.Mutex
	Context         context.Context
	Cancel          context.CancelFunc
}

type DXTaskManager struct {
	Context           context.Context
	Cancel            context.CancelFunc
	Tasks             map[string]*DXTask
	ErrorGroup        *errgroup.Group
	ErrorGroupContext context.Context

	// stopRequested is closed by StopAll: the shutdown goroutine StartAll
	// adds to the group waits on it as well as on ErrorGroupContext, whose
	// cancel belongs to the caller. running counts the goroutines StartAll
	// added, so StopAll waits for those and not for the rest of the group.
	stopRequested chan struct{}
	stopOnce      sync.Once
	running       sync.WaitGroup
	errMu         sync.Mutex
	firstErr      error
}

func (am *DXTaskManager) NewTask(nameId string, startAt string, afterDelaySec int64, onExecute DXTaskOnExecute) (*DXTask, error) {
	ctx, cancel := context.WithCancel(am.Context)
	a := DXTask{
		NameId:        nameId,
		StartAt:       startAt,
		AfterDelaySec: afterDelaySec,
		OnExecute:     onExecute,
		Context:       ctx,
		Cancel:        cancel,
		Log:           log.NewLog(&log.Log, ctx, nameId),
	}
	am.Tasks[nameId] = &a
	return &a, nil
}

func (am *DXTaskManager) StartAll(errorGroup *errgroup.Group, errorGroupContext context.Context) error {
	am.ErrorGroup = errorGroup
	am.ErrorGroupContext = errorGroupContext
	am.stopRequested = make(chan struct{})
	am.stopOnce = sync.Once{}
	am.firstErr = nil
	stopRequested := am.stopRequested

	am.running.Add(1)
	am.ErrorGroup.Go(func() error {
		defer am.running.Done()
		select {
		case <-am.ErrorGroupContext.Done():
		case <-stopRequested:
		}
		log.Log.Info("Task Manager shutting down... start")
		for _, v := range am.Tasks {
			v.StartShutdown()
		}
		log.Log.Info("Task Manager shutting down... done")
		return nil
	})

	for _, v := range am.Tasks {
		err := v.startAndWait(am.ErrorGroup, am)
		if err != nil {
			return err
		}
	}
	return nil
}

// StopAll cancels every task StartAll started, waits until each has ended and
// returns the first error a task ended with. It waits only for the goroutines
// StartAll added: the rest of the error group (an API server, say) is the
// business of whoever stops it.
func (am *DXTaskManager) StopAll() (err error) {
	if am.ErrorGroup == nil {
		return nil
	}
	am.stopOnce.Do(func() {
		if am.stopRequested != nil {
			close(am.stopRequested)
		}
	})
	am.running.Wait()
	am.errMu.Lock()
	defer am.errMu.Unlock()
	return am.firstErr
}

func (am *DXTaskManager) recordError(err error) {
	if err == nil {
		return
	}
	am.errMu.Lock()
	defer am.errMu.Unlock()
	if am.firstErr == nil {
		am.firstErr = err
	}
}

func (a *DXTask) ApplyConfigurations() (err error) {
	configurationTasks, ok := configuration.Manager.Configurations["tasks"]
	if !ok {
		err := log.Log.FatalAndCreateErrorf("Can not find configurationTasks 'tasks' needed to configure the tasks")
		return err
	}
	c := *configurationTasks.Data
	c1, ok := c[a.NameId].(utils.JSON)
	if !ok {
		return nil
	}

	tStartAt, ok := c1["start_at"].(string)
	if ok {
		a.StartAt = tStartAt
	}
	if _, ok := c1["after_delay_sec"]; !ok {
		return nil
	}
	tAfterDelaySec, err := json.GetNumber[int64](c1, "after_delay_sec")
	if err != nil {
		return errors.Wrapf(err, "TASK_CONFIGURATION_AFTER_DELAY_SEC_INVALID:%s", a.NameId)
	}
	a.AfterDelaySec = tAfterDelaySec
	return nil
}

// IsActive reports whether the task's goroutine is running.
func (a *DXTask) IsActive() bool {
	a.runtimeMu.Lock()
	defer a.runtimeMu.Unlock()
	return a.RuntimeIsActive
}

func (a *DXTask) StartAndWait(errorGroup *errgroup.Group) error {
	return a.startAndWait(errorGroup, nil)
}

// sleepAfterDelay sleeps AfterDelaySec seconds and reports false when the
// task's context is cancelled first.
func (a *DXTask) sleepAfterDelay() bool {
	if a.AfterDelaySec <= 0 {
		return a.Context.Err() == nil
	}
	timer := time.NewTimer(time.Duration(a.AfterDelaySec) * time.Second)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-a.Context.Done():
		return false
	}
}

func (a *DXTask) startAndWait(errorGroup *errgroup.Group, am *DXTaskManager) error {
	// Held until the goroutine is handed to the group, with RuntimeIsActive
	// already true, so a shutdown from then on sees the task as active.
	a.runtimeMu.Lock()
	defer a.runtimeMu.Unlock()
	if a.RuntimeIsActive {
		return nil
	}
	err := a.ApplyConfigurations()
	if err != nil {
		return err
	}
	a.RuntimeIsActive = true
	if am != nil {
		am.running.Add(1)
	}
	errorGroup.Go(func() (err error) {
		defer func() {
			a.runtimeMu.Lock()
			a.RuntimeIsActive = false
			a.runtimeMu.Unlock()
			if am != nil {
				am.recordError(err)
				am.running.Done()
			}
		}()
		log.Log.Infof("Starting task [%s] at %s... start", a.NameId, a.StartAt)
		switch a.StartAt {
		case "once":
			log.Log.Infof("Task %s at (%s): Starting task start", a.NameId, a.StartAt)
			err = a.OnExecute(a)
			log.Log.Infof("Task %s at (%s): Task done: %v", a.NameId, a.StartAt, err)
			log.Log.Info("Start AfterDelay sleep...")
			a.sleepAfterDelay()
			log.Log.Info("Finish AfterDelay sleep...")
		case "always":
			var iterationIndex uint64 = 0
			for {
				log.Log.Infof("Task %s:%v at (%s): Execute task start", a.NameId, iterationIndex, a.StartAt)
				err = a.OnExecute(a)
				log.Log.Infof("Task %s:%v at (%s): Execute task done with result err=%v", a.NameId, iterationIndex, a.StartAt, err)
				if err != nil {
					break
				}
				log.Log.Infof("Task %s:%v at (%s): Start AfterDelay sleep... %v sec", a.NameId, iterationIndex, a.StartAt, a.AfterDelaySec)
				if !a.sleepAfterDelay() {
					log.Log.Infof("Task %s:%v at (%s): Cancel triggered...", a.NameId, iterationIndex, a.StartAt)
					break
				}
				log.Log.Infof("Task %s:%v at (%s) Finish AfterDelay sleep...", a.NameId, iterationIndex, a.StartAt)
				iterationIndex++
			}
		case "none":
		default:

		}
		log.Log.Infof("Stopped task [%s] at %s... ", a.NameId, a.StartAt)
		return err
	})
	return nil
}

// StartShutdown cancels the task's context. Cancelling is safe at any time,
// so it does not depend on whether the goroutine has started yet.
func (a *DXTask) StartShutdown() (err error) {
	if a.IsActive() {
		log.Log.Infof("Shutdown task %s start...", a.NameId)
	}
	if a.Cancel != nil {
		a.Cancel()
	}
	return nil
}

var Manager DXTaskManager

func init() {
	ctx, cancel := context.WithCancel(core.RootContext)
	Manager = DXTaskManager{
		Context: ctx,
		Cancel:  cancel,
		Tasks:   map[string]*DXTask{},
	}
}
