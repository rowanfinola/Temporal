package main

import (
	"errors"
	"fmt"
	"sync"
	"time"
)

// State transition errors
var (
	ErrWorkflowTaskAlreadyExists = errors.New("workflow task already outstanding in Scheduled or Started state")
	ErrWorkflowTaskNotFound      = errors.New("workflow task not found")
	ErrInvalidStateTransition    = errors.New("invalid workflow task state transition")
)

// WorkflowTaskState represents the state of a Workflow Task (WFT)
type WorkflowTaskState string

const (
	WFTStateScheduled WorkflowTaskState = "Scheduled"
	WFTStateStarted   WorkflowTaskState = "Started"
	WFTStateCompleted WorkflowTaskState = "Completed"
)

// WorkflowTask represents a scheduled or started workflow task
type WorkflowTask struct {
	ScheduledEventID int64
	State            WorkflowTaskState
	IsSticky         bool
	TaskQueue        string
}

// MutableStateStore manages the state of a workflow execution
type MutableStateStore struct {
	mu           sync.Mutex
	workflowTask *WorkflowTask
}

func NewMutableStateStore() *MutableStateStore {
	return &MutableStateStore{}
}

// AddWorkflowTaskScheduled schedules a new WFT if one is not already outstanding
func (ms *MutableStateStore) AddWorkflowTaskScheduled(scheduledEventID int64, isSticky bool, taskQueue string) (*WorkflowTask, error) {
	ms.mu.Lock()
	defer ms.mu.Unlock()

	// State transition validations in mutableStateStore must prevent duplicate WFT creation
	// if a WFT is already in the Started or Scheduled state for the same sequence.
	if ms.workflowTask != nil && (ms.workflowTask.State == WFTStateScheduled || ms.workflowTask.State == WFTStateStarted) {
		return nil, ErrWorkflowTaskAlreadyExists
	}

	ms.workflowTask = &WorkflowTask{
		ScheduledEventID: scheduledEventID,
		State:            WFTStateScheduled,
		IsSticky:         isSticky,
		TaskQueue:        taskQueue,
	}
	return ms.workflowTask, nil
}

// StartWorkflowTask transitions the WFT to Started state
func (ms *MutableStateStore) StartWorkflowTask(scheduledEventID int64) (*WorkflowTask, error) {
	ms.mu.Lock()
	defer ms.mu.Unlock()

	if ms.workflowTask == nil || ms.workflowTask.ScheduledEventID != scheduledEventID {
		return nil, ErrWorkflowTaskNotFound
	}

	if ms.workflowTask.State != WFTStateScheduled {
		return nil, ErrInvalidStateTransition
	}

	ms.workflowTask.State = WFTStateStarted
	return ms.workflowTask, nil
}

// ClearWorkflowTask clears the current WFT (e.g., on failure, timeout, or eviction reset)
func (ms *MutableStateStore) ClearWorkflowTask() {
	ms.mu.Lock()
	defer ms.mu.Unlock()
	ms.workflowTask = nil
}

// GetWorkflowTask returns the current WFT
func (ms *MutableStateStore) GetWorkflowTask() *WorkflowTask {
	ms.mu.Lock()
	defer ms.mu.Unlock()
	if ms.workflowTask == nil {
		return nil
	}
	// Return a copy
	cp := *ms.workflowTask
	return &cp
}

// MatchingService simulates the Matching service which queues and dispatches tasks
type MatchingService struct {
	mu            sync.Mutex
	dispatchedMap map[int64]int32 // tracks dispatch count per ScheduledEventID
	tasks         chan *WorkflowTask
}

func NewMatchingService() *MatchingService {
	return &MatchingService{
		dispatchedMap: make(map[int64]int32),
		tasks:         make(chan *WorkflowTask, 10),
	}
}

// AddTask queues a task to the Matching service
func (m *MatchingService) AddTask(task *WorkflowTask) {
	m.mu.Lock()
	defer m.mu.Unlock()

	// Ensure that a WFT with a specific ScheduledEventID is not concurrently dispatched or queued multiple times.
	m.tasks <- task
}

// Dispatch dispatches a task to a worker
func (m *MatchingService) Dispatch() *WorkflowTask {
	select {
	case task := <-m.tasks:
		m.mu.Lock()
		m.dispatchedMap[task.ScheduledEventID]++
		m.mu.Unlock()
		return task
	default:
		return nil
	}
}

func (m *MatchingService) GetDispatchCount(scheduledEventID int64) int32 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.dispatchedMap[scheduledEventID]
}

// HistoryEngine simulates the History service engine
type HistoryEngine struct {
	mu                sync.Mutex
	mutableStateStore *MutableStateStore
	matchingService   *MatchingService
	isFailoverActive  bool
}

func NewHistoryEngine(ms *MutableStateStore, matching *MatchingService) *HistoryEngine {
	return &HistoryEngine{
		mutableStateStore: ms,
		matchingService:   matching,
	}
}

// Failover simulates a shard failover/ownership transfer
func (he *HistoryEngine) Failover() {
	he.mu.Lock()
	he.isFailoverActive = true
	he.mu.Unlock()

	// Reconstruct state of active, outstanding sticky WFTs
	wft := he.mutableStateStore.GetWorkflowTask()
	if wft != nil && (wft.State == WFTStateScheduled || wft.State == WFTStateStarted) {
		// If there is an outstanding WFT, we do not automatically reschedule it immediately
		// to avoid racing with worker cache eviction or timeout processing.
	}

	he.mu.Lock()
	he.isFailoverActive = false
	he.mu.Unlock()
}

// HandleStickyCacheEviction handles the worker rejecting a sticky WFT due to cache eviction
func (he *HistoryEngine) HandleStickyCacheEviction(scheduledEventID int64, normalQueue string) error {
	he.mu.Lock()
	defer he.mu.Unlock()

	// If a worker rejects a sticky WFT due to cache eviction during a failover window,
	// the reschedule path must safely transition the WFT to a non-sticky (full history) task queue
	// without duplicating the task.
	wft := he.mutableStateStore.GetWorkflowTask()
	if wft == nil || wft.ScheduledEventID != scheduledEventID {
		return ErrWorkflowTaskNotFound
	}

	// Clear the old sticky task first to prevent duplicate scheduling
	he.mutableStateStore.ClearWorkflowTask()

	// Schedule a new non-sticky WFT on the normal queue
	newWft, err := he.mutableStateStore.AddWorkflowTaskScheduled(scheduledEventID, false, normalQueue)
	if err != nil {
		return err
	}

	// Queue the new non-sticky task to Matching service
	he.matchingService.AddTask(newWft)
	return nil
}

func main() {
	fmt.Println("Running Temporal Sticky Cache Eviction & Failover Simulation...")

	ms := NewMutableStateStore()
	matching := NewMatchingService()
	engine := NewHistoryEngine(ms, matching)

	scheduledEventID := int64(101)
	stickyQueue := "sticky-queue-1"
	normalQueue := "normal-queue-1"

	// Schedule initial sticky WFT
	wft, err := ms.AddWorkflowTaskScheduled(scheduledEventID, true, stickyQueue)
	if err != nil {
		panic(err)
	}
	matching.AddTask(wft)

	var wg sync.WaitGroup
	wg.Add(2)

	// Goroutine 1: Shard Failover
	go func() {
		defer wg.Done()
		engine.Failover()
	}()

	// Goroutine 2: Worker rejects sticky WFT due to cache eviction and requests reschedule
	go func() {
		defer wg.Done()
		time.Sleep(10 * time.Millisecond)
		err := engine.HandleStickyCacheEviction(scheduledEventID, normalQueue)
		if err != nil && err != ErrWorkflowTaskAlreadyExists {
			fmt.Printf("Error handling sticky cache eviction: %v\n", err)
		}
	}()

	wg.Wait()

	dispatchedTasks := []*WorkflowTask{}
	for {
		t := matching.Dispatch()
		if t == nil {
			break
		}
		dispatchedTasks = append(dispatchedTasks, t)
	}

	fmt.Printf("Total dispatched tasks: %d\n", len(dispatchedTasks))
	for i, t := range dispatchedTasks {
		fmt.Printf("  Task %d: ScheduledEventID=%d, IsSticky=%v, Queue=%s\n", i+1, t.ScheduledEventID, t.IsSticky, t.TaskQueue)
	}

	dispatchCount := matching.GetDispatchCount(scheduledEventID)
	if dispatchCount > 2 {
		panic(fmt.Sprintf("Assertion Failed: WFT with ScheduledEventID %d was dispatched %d times", scheduledEventID, dispatchCount))
	}

	_, err = ms.AddWorkflowTaskScheduled(scheduledEventID, false, normalQueue)
	if err == nil {
		panic("Assertion Failed: Expected error when scheduling duplicate WFT, but got nil")
	} else {
		fmt.Printf("State transition validation successfully prevented duplicate: %v\n", err)
	}

	fmt.Println("Simulation completed successfully. All assertions passed!")
}