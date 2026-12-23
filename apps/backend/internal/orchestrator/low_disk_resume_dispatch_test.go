package orchestrator

import (
	"context"
	"testing"
	"time"

	agentruntime "github.com/kandev/kandev/internal/agent/runtime"
	"github.com/kandev/kandev/internal/orchestrator/messagequeue"
	"github.com/kandev/kandev/internal/orchestrator/watcher"
	"github.com/kandev/kandev/internal/task/models"
	"github.com/stretchr/testify/require"
)

func TestLowDiskResumeLimit(t *testing.T) {
	service, _ := newLowDiskResumeFixture(t)
	record := waitingLowDiskResumeRecord()
	record.ResumeCount = lowDiskResumeMaxCount
	setLowDiskResumeRecord(t, service, record)

	service.dispatchLowDiskResume(context.Background(), "session-low-disk", "submission-low-disk")

	current := loadLowDiskResumeRecord(t, service)
	require.NotNil(t, current)
	require.Equal(t, lowDiskResumeMaxCount, current.ResumeCount)
	require.Equal(t, models.LowDiskResumeWaiting, current.DispatchState)
	identity, err := service.messageQueue.ResolveSessionIdentity(context.Background(), "task-low-disk", "session-low-disk")
	require.NoError(t, err)
	status, err := service.messageQueue.Snapshot(context.Background(), identity)
	require.NoError(t, err)
	require.Empty(t, status.Entries)
}

func TestLowDiskResumeDispatchRecoversFailedPromptStream(t *testing.T) {
	service, manager := newLowDiskResumeFixture(t)
	setLowDiskResumeRecord(t, service, waitingLowDiskResumeRecord())
	ready := false
	manager.mockAgentManager.isAgentReadyFn = func(context.Context, string) bool { return ready }
	manager.recoverPrompt = func(context.Context, string) error {
		ready = true
		return nil
	}

	service.dispatchLowDiskResume(context.Background(), "session-low-disk", "submission-low-disk")

	current := loadLowDiskResumeRecord(t, service)
	require.NotNil(t, current)
	require.Equal(t, models.LowDiskResumeSending, current.DispatchState)
	require.Equal(t, 1, current.ResumeCount)
}

func TestLowDiskResumeReceiptReplayDoesNotClearRecord(t *testing.T) {
	service, _ := newLowDiskResumeFixture(t)
	setLowDiskResumeRecord(t, service, waitingLowDiskResumeRecord())

	err := service.WithUserQueueAdmission(context.Background(), "session-low-disk", func() (bool, error) {
		return false, nil
	})

	require.NoError(t, err)
	require.NotNil(t, loadLowDiskResumeRecord(t, service), "a replay did not admit new user input")
}

func TestLowDiskResumeQueuedMessageRequiresCurrentRecord(t *testing.T) {
	service, _ := newLowDiskResumeFixture(t)
	record := waitingLowDiskResumeRecord()
	record.DispatchState = models.LowDiskResumeSending
	record.ResumeCount = 1
	setLowDiskResumeRecord(t, service, record)
	message := &messagequeue.QueuedMessage{
		ID: "queue-low-disk", SessionID: "session-low-disk",
		Metadata: map[string]interface{}{
			lowDiskResumeMetadataID: "submission-low-disk",
			"low_disk_resume_count": 1,
		},
	}

	current, err := service.lowDiskResumeQueueEntryCurrent(context.Background(), message)
	require.NoError(t, err)
	require.True(t, current, "a queue insert with an unsaved queue ID remains authorized by its sending record")

	record.QueueMessageID = "another-queue-id"
	setLowDiskResumeRecord(t, service, record)
	current, err = service.lowDiskResumeQueueEntryCurrent(context.Background(), message)
	require.NoError(t, err)
	require.False(t, current, "a queue row must match a saved queue identity")

	record.QueueMessageID = message.ID
	record.ResumeCount++
	setLowDiskResumeRecord(t, service, record)
	current, err = service.lowDiskResumeQueueEntryCurrent(context.Background(), message)
	require.NoError(t, err)
	require.False(t, current, "a stale attempt must not retain dispatch authority")
}

func TestLowDiskResumeClearedRecordRevokesUnlinkedQueueRow(t *testing.T) {
	service, _ := newLowDiskResumeFixture(t)
	record := waitingLowDiskResumeRecord()
	record.DispatchState = models.LowDiskResumeSending
	record.ResumeCount = 1
	setLowDiskResumeRecord(t, service, record)
	identity, err := service.messageQueue.ResolveSessionIdentity(
		context.Background(), "task-low-disk", "session-low-disk",
	)
	require.NoError(t, err)
	queued, _, accepted, err := service.messageQueue.QueueLifecycleMessageWithCoalesceKeyForSession(
		context.Background(), identity, lowDiskResumePrompt, "", messagequeue.QueuedByServer,
		false, nil, map[string]interface{}{
			lowDiskResumeMetadataID: record.SubmissionID,
			"low_disk_resume_count": record.ResumeCount,
		}, "low-disk-resume:"+record.SubmissionID, true,
	)
	require.NoError(t, err)
	require.True(t, accepted)
	require.NotNil(t, queued)

	service.clearLowDiskResumeRecord(context.Background(), identity.SessionID)
	current, err := service.lowDiskResumeQueueEntryCurrent(context.Background(), queued)
	require.NoError(t, err)
	require.False(t, current, "clearing metadata revokes an inserted row even when its ID was never saved")
	service.discardSupersededLowDiskResumeQueueEntry(context.Background(), nil, queued)

	status, err := service.messageQueue.Snapshot(context.Background(), identity)
	require.NoError(t, err)
	require.Empty(t, status.Entries)
}

func TestLowDiskResumeQueueIdentityCASFailureRemovesQueuedEntry(t *testing.T) {
	service, _ := newLowDiskResumeFixture(t)
	record := waitingLowDiskResumeRecord()
	sending := recordForCAS(record, record.ResumeCount+1)
	setLowDiskResumeRecord(t, service, sending)
	identity, err := service.messageQueue.ResolveSessionIdentity(
		context.Background(), "task-low-disk", "session-low-disk",
	)
	require.NoError(t, err)
	queued, _, accepted, err := service.messageQueue.QueueLifecycleMessageWithCoalesceKeyForSession(
		context.Background(), identity, lowDiskResumePrompt, "", messagequeue.QueuedByServer,
		false, nil, map[string]interface{}{
			lowDiskResumeMetadataID: record.SubmissionID,
			"low_disk_resume_count": sending.ResumeCount,
		}, "low-disk-resume:"+record.SubmissionID, true,
	)
	require.NoError(t, err)
	require.True(t, accepted)
	require.NotNil(t, queued)

	service.clearLowDiskResumeRecord(context.Background(), identity.SessionID)
	sending.QueueMessageID = queued.ID
	require.False(t, service.persistLowDiskResumeQueueIdentity(
		context.Background(), identity.SessionID, record, sending, queued,
	))

	status, err := service.messageQueue.Snapshot(context.Background(), identity)
	require.NoError(t, err)
	require.Empty(t, status.Entries, "a failed metadata CAS must remove the orphaned queue entry")
}

func TestLowDiskResumeRestart(t *testing.T) {
	service, _ := newLowDiskResumeFixture(t)
	setLowDiskResumeRecord(t, service, waitingLowDiskResumeRecord())
	parent, cancelParent := context.WithCancel(context.Background())
	t.Cleanup(cancelParent)
	service.recoveryLifecycleCtx = parent
	started := make(chan struct{}, 1)
	service.lowDiskResumeWait = func(ctx context.Context, _ time.Duration) error {
		started <- struct{}{}
		<-ctx.Done()
		return ctx.Err()
	}
	service.observeLowDiskResumeStorageChanged(context.Background(), "session-low-disk")
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("waiting resume was not scheduled after runtime restoration")
	}
	service.stopLowDiskResumeWorkers()
	cancelParent()
	require.NotNil(t, loadLowDiskResumeRecord(t, service))

	record := waitingLowDiskResumeRecord()
	record.DispatchState = models.LowDiskResumeSending
	record.ResumeCount = 1
	setLowDiskResumeRecord(t, service, record)
	service.resetLowDiskResumeWorkers()
	service.recoveryLifecycleCtx = context.Background()
	service.observeLowDiskResumeStorageChanged(context.Background(), "session-low-disk")
	service.lowDiskResumeMu.Lock()
	defer service.lowDiskResumeMu.Unlock()
	require.Empty(t, service.lowDiskResumeTimers, "an uncertain send must not replay after restart")
}

func TestLowDiskResumeEligibility(t *testing.T) {
	for _, tc := range []struct {
		reason string
		want   bool
	}{
		{models.AgentStorageReasonDiskSpaceLow, true},
		{models.AgentStorageReasonFilesystemFull, true},
		{models.AgentStorageReasonDiskQuotaExceeded, true},
		{models.AgentStorageReasonJournalLimitReached, false},
		{models.AgentStorageReasonStreamLimitReached, false},
		{models.AgentStorageReasonWriteFailed, false},
	} {
		data := watcher.AgentEventData{Storage: &models.AgentErrorStorage{Reason: tc.reason}}
		_, got := lowDiskStorageForEvent(data)
		require.Equalf(t, tc.want, got, "reason %q", tc.reason)
	}
	_, lowDisk := lowDiskStorageForEvent(watcher.AgentEventData{ErrorMessage: "no space left on device"})
	require.False(t, lowDisk, "error text without typed storage evidence must not opt into resume")
}

func TestLowDiskResumeAcceptsWritableCapacityWarning(t *testing.T) {
	service, manager := newLowDiskResumeFixture(t)
	manager.setObservation(agentruntime.RuntimeStorageObservation{
		ExecutionID: "execution-low-disk", TaskID: "task-low-disk", SessionID: "session-low-disk",
		State: "warning", ReceivedAt: time.Now().UTC(), PressureReceivedAt: time.Now().UTC(), AgeSeconds: 0,
	})

	_, healthy := service.lowDiskResumeStorageObservation("session-low-disk", time.Now().UTC())

	require.True(t, healthy, "an advisory warning does not mean storage is unwritable")
}

func TestLowDiskResumeRejectsStalePressureObservation(t *testing.T) {
	service, manager := newLowDiskResumeFixture(t)
	now := time.Now().UTC()
	manager.setObservation(agentruntime.RuntimeStorageObservation{
		ExecutionID: "execution-low-disk", TaskID: "task-low-disk", SessionID: "session-low-disk",
		State: "normal", ReceivedAt: now, PressureReceivedAt: now.Add(-lowDiskResumeObservationTTL),
	})

	_, healthy := service.lowDiskResumeStorageObservation("session-low-disk", now)

	require.False(t, healthy, "fresh capacity does not refresh stale delivery-pressure evidence")
}

func TestLowDiskResumeRetriesUntilObservationFresh(t *testing.T) {
	service, manager := newLowDiskResumeFixture(t)
	setLowDiskResumeRecord(t, service, waitingLowDiskResumeRecord())
	stale := time.Now().UTC().Add(-lowDiskResumeObservationTTL - time.Second)
	manager.setObservation(agentruntime.RuntimeStorageObservation{
		ExecutionID: "execution-low-disk", TaskID: "task-low-disk", SessionID: "session-low-disk",
		State: "normal", ReceivedAt: stale, PressureReceivedAt: stale,
	})

	started := make(chan time.Duration, 2)
	releaseRetry := make(chan struct{})
	service.lowDiskResumeWait = func(ctx context.Context, delay time.Duration) error {
		started <- delay
		if delay == lowDiskResumeObservationRetry {
			select {
			case <-releaseRetry:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		<-ctx.Done()
		return ctx.Err()
	}
	service.mu.Lock()
	service.recoveryLifecycleCtx = context.Background()
	service.mu.Unlock()

	service.observeLowDiskResumeStorageChanged(context.Background(), "session-low-disk")
	select {
	case delay := <-started:
		require.Equal(t, lowDiskResumeObservationRetry, delay)
	case <-time.After(time.Second):
		t.Fatal("stale runtime observations did not schedule a refresh check")
	}
	manager.setObservation(agentruntime.RuntimeStorageObservation{
		ExecutionID: "execution-low-disk", TaskID: "task-low-disk", SessionID: "session-low-disk",
		State: "normal", ReceivedAt: time.Now().UTC(), PressureReceivedAt: time.Now().UTC(),
	})
	close(releaseRetry)
	select {
	case delay := <-started:
		require.Equal(t, lowDiskResumeHealthyWindow, delay)
	case <-time.After(time.Second):
		t.Fatal("fresh runtime observations did not start the healthy window")
	}
	service.stopLowDiskResumeWorkers()
}

func TestLowDiskStorageStopExcludesOtherSessionKinds(t *testing.T) {
	service, _ := newLowDiskResumeFixture(t)
	session, err := service.repo.GetTaskSession(context.Background(), "session-low-disk")
	require.NoError(t, err)
	base := watcher.AgentEventData{
		TaskID: "task-low-disk", SessionID: "session-low-disk", AgentExecutionID: "execution-low-disk",
		DeliveryIncarnationID: "incarnation-low-disk", DeliveryHarnessGeneration: 1,
		DeliveryStreamID: "stream-low-disk", DeliverySequence: 1,
		DeliverySubmissionID: "submission-low-disk", DeliveryOutcome: string(models.DeliverySubmissionCancelled),
		Storage: &models.AgentErrorStorage{Reason: models.AgentStorageReasonFilesystemFull},
	}

	for _, tc := range []struct {
		name    string
		mutate  func(*watcher.AgentEventData, *models.TaskSession)
		setTask func(*testing.T)
	}{
		{name: "dynamic route", mutate: func(data *watcher.AgentEventData, _ *models.TaskSession) { data.DynamicRouteAttempt = true }},
		{name: "passthrough", mutate: func(_ *watcher.AgentEventData, session *models.TaskSession) { session.IsPassthrough = true }},
		{name: "run owner", mutate: func(data *watcher.AgentEventData, _ *models.TaskSession) { data.OwnerKind = "run" }},
		{name: "missing durable cause identity", mutate: func(data *watcher.AgentEventData, _ *models.TaskSession) { data.DeliverySubmissionID = "" }},
		{name: "office task", setTask: func(t *testing.T) {
			t.Helper()
			task, getErr := service.repo.GetTask(context.Background(), "task-low-disk")
			require.NoError(t, getErr)
			task.IsFromOffice = true
			require.NoError(t, service.repo.UpdateTask(context.Background(), task))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dataCopy, sessionCopy := base, *session
			if tc.setTask != nil {
				tc.setTask(t)
				defer func() {
					task, getErr := service.repo.GetTask(context.Background(), "task-low-disk")
					require.NoError(t, getErr)
					task.IsFromOffice = false
					require.NoError(t, service.repo.UpdateTask(context.Background(), task))
				}()
			}
			if tc.mutate != nil {
				tc.mutate(&dataCopy, &sessionCopy)
			}
			require.False(t, service.lowDiskStorageStopEligible(context.Background(), dataCopy, &sessionCopy))
		})
	}
}

func TestLowDiskStorageStopDoesNotConsumeCompletedTurn(t *testing.T) {
	service, _ := newLowDiskResumeFixture(t)
	session, err := service.repo.GetTaskSession(context.Background(), "session-low-disk")
	require.NoError(t, err)
	data := watcher.AgentEventData{
		TaskID: "task-low-disk", SessionID: "session-low-disk", AgentExecutionID: "execution-low-disk",
		DeliveryIncarnationID: "incarnation-low-disk", DeliveryHarnessGeneration: 1,
		DeliveryStreamID: "stream-low-disk", DeliverySequence: 1,
		DeliverySubmissionID: "submission-low-disk",
		DeliveryOutcome:      string(models.DeliverySubmissionCompleted),
		Storage:              &models.AgentErrorStorage{Reason: models.AgentStorageReasonFilesystemFull},
	}

	require.False(t, service.lowDiskStorageStopEligible(context.Background(), data, session))
}
