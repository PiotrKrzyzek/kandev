package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"time"

	"github.com/google/uuid"
	agentruntime "github.com/kandev/kandev/internal/agent/runtime"
	"github.com/kandev/kandev/internal/agentctl/types/streams"
	"github.com/kandev/kandev/internal/orchestrator/messagequeue"
	"github.com/kandev/kandev/internal/orchestrator/watcher"
	"github.com/kandev/kandev/internal/task/models"
	"github.com/kandev/kandev/internal/task/repository"
	v1 "github.com/kandev/kandev/pkg/api/v1"
	"go.uber.org/zap"
)

const (
	lowDiskResumeHealthyWindow     = 60 * time.Second
	lowDiskResumeObservationRetry  = 10 * time.Second
	lowDiskResumeObservationTTL    = 90 * time.Second
	lowDiskResumeMaxCount          = 3
	lowDiskResumePrompt            = "You were stopped because disk space ran low. Space is available again. Check the state of any command that was running, then continue."
	lowDiskResumeMetadataID        = "low_disk_resume_submission_id"
	lowDiskResumeLimitNotice       = "Automatic continuation stopped after repeated storage pressure. Free storage, then send a message to continue this session."
	lowDiskResumeUnavailableNotice = "Automatic continuation could not be scheduled after storage pressure stopped this session. Free storage, then send a message to continue."
	lowDiskResumeRetainedNotice    = "Automatic continuation could not be scheduled after storage pressure interrupted this prompt. Free storage, then stop and resume this session to continue."
)

var errLowDiskResumeSuperseded = errors.New("low-disk continuation was superseded by cancellation")

type lowDiskResumeTimer struct {
	key      string
	cancel   context.CancelFunc
	dispatch bool
}

type lowDiskResumeMetadataCAS interface {
	SetSessionMetadataKeyIfAbsent(context.Context, string, string, interface{}) (bool, error)
	SetSessionMetadataKeyIfJSONValue(context.Context, string, string, interface{}, interface{}) (bool, error)
	RemoveSessionMetadataKeyIfJSONValue(context.Context, string, string, interface{}) (bool, error)
}

func (s *Service) acquireLowDiskResumeAdmissionLock(sessionID string) func() {
	if sessionID == "" {
		return func() {}
	}
	hash := fnv.New32a()
	_, _ = hash.Write([]byte(sessionID))
	lock := &s.lowDiskResumeAdmissionMux[hash.Sum32()%uint32(len(s.lowDiskResumeAdmissionMux))]
	lock.Lock()
	return lock.Unlock
}

func waitForLowDiskResumeWindow(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (s *Service) resetLowDiskResumeWorkers() {
	s.lowDiskResumeMu.Lock()
	defer s.lowDiskResumeMu.Unlock()
	s.lowDiskResumeStopped = false
	s.lowDiskResumeTimers = make(map[string]*lowDiskResumeTimer)
}

func (s *Service) stopLowDiskResumeWorkers() {
	s.lowDiskResumeMu.Lock()
	s.lowDiskResumeStopped = true
	for sessionID, worker := range s.lowDiskResumeTimers {
		worker.cancel()
		delete(s.lowDiskResumeTimers, sessionID)
	}
	s.lowDiskResumeMu.Unlock()
	s.lowDiskResumeWorkers.Wait()
}

func (s *Service) cancelLowDiskResumeTimer(sessionID string) {
	s.lowDiskResumeMu.Lock()
	if worker := s.lowDiskResumeTimers[sessionID]; worker != nil {
		worker.cancel()
		delete(s.lowDiskResumeTimers, sessionID)
	}
	s.lowDiskResumeMu.Unlock()
}

func (s *Service) observeLowDiskResumeStorageChanged(ctx context.Context, sessionID string) {
	if sessionID == "" || s.repo == nil {
		return
	}
	session, err := s.repo.GetTaskSession(ctx, sessionID)
	if err != nil || session == nil {
		s.cancelLowDiskResumeTimer(sessionID)
		return
	}
	record, ok := models.LoadLowDiskResumeRecord(session.Metadata)
	if !ok || record.DispatchState != models.LowDiskResumeWaiting || record.ResumeCount >= lowDiskResumeMaxCount {
		s.cancelLowDiskResumeTimer(sessionID)
		return
	}
	now := time.Now().UTC()
	if _, healthy := s.lowDiskResumeStorageObservation(sessionID, now); healthy {
		lifecycleCtx := s.recoveryLifecycleContext()
		if lifecycleCtx != nil {
			s.scheduleLowDiskResume(lifecycleCtx, sessionID, record)
		}
		return
	}
	observation, observed := s.runtimeStorageObservation(sessionID)
	if !observed || (observation.State != "normal" && observation.State != "warning") {
		s.cancelLowDiskResumeTimer(sessionID)
		return
	}
	pressureFresh := lowDiskResumePressureObservationFresh(observation, now)
	if pressureFresh && (observation.WritePressure || observation.ProducerPaused || observation.FailureStorage != nil) {
		s.cancelLowDiskResumeTimer(sessionID)
		return
	}
	lifecycleCtx := s.recoveryLifecycleContext()
	if lifecycleCtx == nil {
		return
	}
	if !lowDiskResumeCapacityObservationFresh(observation, now) || !pressureFresh {
		s.scheduleLowDiskResumeAfter(lifecycleCtx, sessionID, record, lowDiskResumeObservationRetry, false)
		return
	}
	s.cancelLowDiskResumeTimer(sessionID)
}

func (s *Service) runtimeStorageObservation(
	sessionID string,
) (agentruntime.RuntimeStorageObservation, bool) {
	if s == nil || s.agentManager == nil || sessionID == "" {
		return agentruntime.RuntimeStorageObservation{}, false
	}
	provider, ok := s.agentManager.(runtimeStorageObservationProvider)
	if !ok {
		return agentruntime.RuntimeStorageObservation{}, false
	}
	return provider.RuntimeStorageObservation(sessionID)
}

func lowDiskResumeCapacityObservationFresh(
	observation agentruntime.RuntimeStorageObservation,
	now time.Time,
) bool {
	if observation.State != "normal" && observation.State != "warning" {
		return false
	}
	if observation.ReceivedAt.IsZero() {
		return false
	}
	age := now.Sub(observation.ReceivedAt.UTC())
	return age >= 0 && age <= lowDiskResumeObservationTTL
}

func lowDiskResumePressureObservationFresh(
	observation agentruntime.RuntimeStorageObservation,
	now time.Time,
) bool {
	if observation.PressureReceivedAt.IsZero() {
		return false
	}
	age := now.Sub(observation.PressureReceivedAt.UTC())
	return age >= 0 && age <= lowDiskResumeObservationTTL
}

func (s *Service) startLowDiskResumeRecovery(ctx context.Context) {
	if s.repo == nil || ctx == nil {
		return
	}
	sessions, err := s.repo.ListActiveTaskSessions(ctx)
	if err != nil {
		s.logger.Warn("failed to load pending low-disk continuations at startup", zap.Error(err))
		return
	}
	for _, session := range sessions {
		if session != nil {
			s.observeLowDiskResumeStorageChanged(ctx, session.ID)
		}
	}
}

func (s *Service) lowDiskResumeStorageObservation(
	sessionID string,
	now time.Time,
) (agentruntime.RuntimeStorageObservation, bool) {
	if s == nil || s.agentManager == nil || sessionID == "" {
		return agentruntime.RuntimeStorageObservation{}, false
	}
	provider, ok := s.agentManager.(runtimeStorageObservationProvider)
	if !ok {
		return agentruntime.RuntimeStorageObservation{}, false
	}
	observation, ok := provider.RuntimeStorageObservation(sessionID)
	if !ok || (observation.State != "normal" && observation.State != "warning") ||
		observation.WritePressure || observation.ProducerPaused ||
		observation.FailureStorage != nil {
		return observation, false
	}
	if !observation.ReceivedAt.IsZero() {
		age := now.Sub(observation.ReceivedAt.UTC())
		if age < 0 || age > lowDiskResumeObservationTTL {
			return observation, false
		}
	} else {
		return observation, false
	}
	if observation.PressureReceivedAt.IsZero() {
		return observation, false
	}
	pressureAge := now.Sub(observation.PressureReceivedAt.UTC())
	if pressureAge < 0 || pressureAge > lowDiskResumeObservationTTL {
		return observation, false
	}
	return observation, true
}

func (s *Service) scheduleLowDiskResume(
	parent context.Context,
	sessionID string,
	record *models.LowDiskResumeRecord,
) {
	delay := s.lowDiskResumeHealthyFor
	if delay <= 0 {
		delay = lowDiskResumeHealthyWindow
	}
	s.scheduleLowDiskResumeAfter(parent, sessionID, record, delay, true)
}

func (s *Service) scheduleLowDiskResumeAfter(
	parent context.Context,
	sessionID string,
	record *models.LowDiskResumeRecord,
	delay time.Duration,
	dispatch bool,
) {
	if parent == nil || record == nil || sessionID == "" {
		return
	}
	key := record.SubmissionID + ":" + string(record.DispatchState) + ":" + time.Duration(record.ResumeCount).String()
	s.lowDiskResumeMu.Lock()
	if s.lowDiskResumeStopped {
		s.lowDiskResumeMu.Unlock()
		return
	}
	if s.lowDiskResumeTimers == nil {
		s.lowDiskResumeTimers = make(map[string]*lowDiskResumeTimer)
	}
	if existing := s.lowDiskResumeTimers[sessionID]; existing != nil {
		if existing.key == key {
			s.lowDiskResumeMu.Unlock()
			return
		}
		existing.cancel()
		delete(s.lowDiskResumeTimers, sessionID)
	}
	ctx, cancel := context.WithCancel(parent)
	worker := &lowDiskResumeTimer{key: key, cancel: cancel, dispatch: dispatch}
	s.lowDiskResumeTimers[sessionID] = worker
	s.lowDiskResumeWorkers.Add(1)
	wait := s.lowDiskResumeWait
	if wait == nil {
		wait = waitForLowDiskResumeWindow
	}
	logScheduled := s.logger.Info
	if !dispatch {
		logScheduled = s.logger.Debug
	}
	logScheduled("scheduled low-disk continuation",
		zap.String("session_id", sessionID),
		zap.String("submission_id", record.SubmissionID),
		zap.String("storage_reason", record.StorageReason),
		zap.Int("resume_count", record.ResumeCount+1))
	s.lowDiskResumeMu.Unlock()

	go func() {
		defer s.lowDiskResumeWorkers.Done()
		defer cancel()
		if err := wait(ctx, delay); err != nil || ctx.Err() != nil {
			s.finishLowDiskResumeTimer(sessionID, worker)
			return
		}
		s.finishLowDiskResumeTimer(sessionID, worker)
		if ctx.Err() == nil && worker.dispatch {
			s.dispatchLowDiskResume(ctx, sessionID, record.SubmissionID)
		} else if ctx.Err() == nil {
			s.observeLowDiskResumeStorageChanged(ctx, sessionID)
		}
	}()
}

func (s *Service) finishLowDiskResumeTimer(sessionID string, worker *lowDiskResumeTimer) {
	s.lowDiskResumeMu.Lock()
	if s.lowDiskResumeTimers[sessionID] == worker {
		delete(s.lowDiskResumeTimers, sessionID)
	}
	s.lowDiskResumeMu.Unlock()
}

func (s *Service) dispatchLowDiskResume(ctx context.Context, sessionID, expectedSubmissionID string) {
	releaseAdmission := s.acquireLowDiskResumeAdmissionLock(sessionID)
	record, raw, exists, err := s.loadLowDiskResume(ctx, sessionID)
	if err != nil || !exists || record == nil || record.SubmissionID != expectedSubmissionID ||
		record.DispatchState != models.LowDiskResumeWaiting || record.ResumeCount >= lowDiskResumeMaxCount {
		releaseAdmission()
		return
	}
	_, _, identity, ready := s.lowDiskResumeDispatchEligible(ctx, sessionID, record)
	if !ready {
		releaseAdmission()
		s.observeLowDiskResumeStorageChanged(ctx, sessionID)
		return
	}
	status, err := s.messageQueue.Snapshot(ctx, identity)
	if err != nil {
		releaseAdmission()
		s.observeLowDiskResumeStorageChanged(ctx, sessionID)
		return
	}
	for i := range status.Entries {
		if isUserQueuedEntry(status.Entries[i]) {
			s.clearLowDiskResumeRecord(ctx, sessionID)
			releaseAdmission()
			if s.executor != nil {
				drainCtx := context.WithoutCancel(ctx)
				if _, drainErr := s.drainQueuedMessageForPromptableSessionForIdentity(drainCtx, identity); drainErr != nil {
					s.logger.Warn("failed to drain user message after low-disk recovery",
						zap.String("session_id", sessionID), zap.Error(drainErr))
				}
			}
			return
		}
	}

	sending := *record
	sending.DispatchState = models.LowDiskResumeSending
	sending.ResumeCount++
	sending.QueueMessageID = ""
	updated, err := s.setLowDiskResumeIfCurrent(ctx, sessionID, raw, sending)
	if err != nil || !updated {
		releaseAdmission()
		s.observeLowDiskResumeStorageChanged(ctx, sessionID)
		return
	}
	queued, _, accepted, err := s.messageQueue.QueueLifecycleMessageWithCoalesceKeyForSession(
		ctx, identity, lowDiskResumePrompt, "", messagequeue.QueuedByServer,
		false, nil, map[string]interface{}{
			lowDiskResumeMetadataID: expectedSubmissionID,
			"low_disk_resume_count": sending.ResumeCount,
		}, "low-disk-resume:"+expectedSubmissionID, true,
	)
	if err == nil && !accepted {
		_, revertErr := s.setLowDiskResumeIfCurrent(ctx, sessionID, sending, *record)
		if revertErr != nil {
			s.logger.Warn("failed to restore low-disk continuation after queue refusal",
				zap.String("session_id", sessionID), zap.Error(revertErr))
		}
		s.logger.Info("low-disk continuation was refused by the session queue",
			zap.String("session_id", sessionID),
			zap.String("submission_id", expectedSubmissionID),
			zap.String("storage_reason", record.StorageReason),
			zap.Int("resume_count", record.ResumeCount))
		releaseAdmission()
		s.observeLowDiskResumeStorageChanged(ctx, sessionID)
		return
	}
	if err != nil {
		// The insert may have committed before an error was observed. Sending is
		// intentionally durable so a restart cannot repeat an uncertain write.
		releaseAdmission()
		return
	}
	if queued != nil {
		sending.QueueMessageID = queued.ID
		if _, updateErr := s.setLowDiskResumeIfCurrent(ctx, sessionID, recordForCAS(*record, sending.ResumeCount), sending); updateErr != nil {
			s.logger.Warn("failed to store low-disk continuation queue identity",
				zap.String("session_id", sessionID), zap.Error(updateErr))
			if _, removeErr := s.messageQueue.RemoveEntryWithEntry(ctx, sessionID, queued.ID); removeErr != nil &&
				!errors.Is(removeErr, messagequeue.ErrEntryNotFound) {
				s.logger.Warn("failed to remove continuation after queue identity persistence failed",
					zap.String("session_id", sessionID), zap.String("queue_message_id", queued.ID), zap.Error(removeErr))
			}
		}
	}
	releaseAdmission()
	s.logger.Info("queued low-disk continuation",
		zap.String("session_id", sessionID),
		zap.String("submission_id", expectedSubmissionID),
		zap.String("storage_reason", record.StorageReason),
		zap.Int("resume_count", sending.ResumeCount))
	s.publishQueueStatusEventForIdentity(ctx, identity)
	if s.executor != nil {
		if _, err := s.drainQueuedMessageForPromptableSessionForIdentity(ctx, identity); err != nil {
			s.logger.Warn("failed to drain low-disk continuation through the session queue",
				zap.String("session_id", sessionID), zap.Error(err))
		}
	}
}

func recordForCAS(record models.LowDiskResumeRecord, count int) models.LowDiskResumeRecord {
	record.DispatchState = models.LowDiskResumeSending
	record.ResumeCount = count
	record.QueueMessageID = ""
	return record
}

func (s *Service) lowDiskResumeDispatchEligible(
	ctx context.Context,
	sessionID string,
	record *models.LowDiskResumeRecord,
) (*models.TaskSession, *models.Task, messagequeue.QueueSessionIdentity, bool) {
	if s.repo == nil || s.agentManager == nil || s.messageQueue == nil || record == nil {
		return nil, nil, messagequeue.QueueSessionIdentity{}, false
	}
	session, err := s.repo.GetTaskSession(ctx, sessionID)
	if err != nil || session == nil || session.TaskID == "" || session.IsPassthrough ||
		session.State != models.TaskSessionStateWaitingForInput {
		return nil, nil, messagequeue.QueueSessionIdentity{}, false
	}
	if s.isSessionResetInProgress(sessionID) {
		return nil, nil, messagequeue.QueueSessionIdentity{}, false
	}
	task, err := s.repo.GetTask(ctx, session.TaskID)
	if err != nil || task == nil {
		return nil, nil, messagequeue.QueueSessionIdentity{}, false
	}
	if task.ArchivedAt != nil || task.IsFromOffice || models.IsAutomationTaskOrigin(task.Origin) ||
		task.WorkflowStepID != record.WorkflowStepID {
		s.clearLowDiskResumeRecord(ctx, sessionID)
		return nil, nil, messagequeue.QueueSessionIdentity{}, false
	}
	if s.isCancelInFlight(sessionID) {
		return nil, nil, messagequeue.QueueSessionIdentity{}, false
	}
	if s.sessionHasPendingClarification(ctx, sessionID) || s.sessionHasLivePendingPermission(ctx, sessionID) {
		s.clearLowDiskResumeRecord(ctx, sessionID)
		return nil, nil, messagequeue.QueueSessionIdentity{}, false
	}
	activeTurnID, err := s.peekActiveTurnID(ctx, sessionID)
	if err != nil {
		return nil, nil, messagequeue.QueueSessionIdentity{}, false
	}
	if activeTurnID != "" {
		s.clearLowDiskResumeRecord(ctx, sessionID)
		return nil, nil, messagequeue.QueueSessionIdentity{}, false
	}
	block, err := s.GetOpenSessionRecoveryBlock(ctx, sessionID)
	if err != nil {
		return nil, nil, messagequeue.QueueSessionIdentity{}, false
	}
	if block != nil {
		s.clearLowDiskResumeRecord(ctx, sessionID)
		return nil, nil, messagequeue.QueueSessionIdentity{}, false
	}
	executionID, err := s.agentManager.GetExecutionIDForSession(ctx, sessionID)
	if err != nil || executionID == "" || !s.agentManager.IsAgentReadyForPrompt(ctx, sessionID) {
		return nil, nil, messagequeue.QueueSessionIdentity{}, false
	}
	observation, healthy := s.lowDiskResumeStorageObservation(sessionID, time.Now().UTC())
	if !healthy || observation.ExecutionID != executionID {
		return nil, nil, messagequeue.QueueSessionIdentity{}, false
	}
	identity, err := s.resolveQueueIdentityForSession(ctx, session)
	if err != nil || identity.TaskID != task.ID {
		return nil, nil, messagequeue.QueueSessionIdentity{}, false
	}
	return session, task, identity, true
}

func isUserQueuedEntry(entry messagequeue.QueuedMessage) bool {
	return !messagequeue.IsReservedQueuedBy(entry.QueuedBy)
}

func (s *Service) loadLowDiskResume(
	ctx context.Context,
	sessionID string,
) (*models.LowDiskResumeRecord, interface{}, bool, error) {
	if s.repo == nil {
		return nil, nil, false, errors.New("low-disk resume repository is unavailable")
	}
	session, err := s.repo.GetTaskSession(ctx, sessionID)
	if err != nil {
		return nil, nil, false, err
	}
	if session == nil || session.Metadata == nil {
		return nil, nil, false, nil
	}
	raw, exists := session.Metadata[models.SessionMetaKeyLowDiskResume]
	if !exists || raw == nil {
		return nil, raw, false, nil
	}
	record, valid := models.LoadLowDiskResumeRecord(session.Metadata)
	if !valid {
		return nil, raw, false, errors.New("low-disk resume record is malformed")
	}
	return record, raw, true, nil
}

func (s *Service) setLowDiskResumeIfCurrent(
	ctx context.Context,
	sessionID string,
	expected interface{}, record models.LowDiskResumeRecord,
) (bool, error) {
	return s.setLowDiskResumeValueIfCurrent(ctx, sessionID, expected, record)
}

func (s *Service) setLowDiskResumeValueIfCurrent(
	ctx context.Context,
	sessionID string,
	expected, value interface{},
) (bool, error) {
	cas, ok := s.repo.(lowDiskResumeMetadataCAS)
	if !ok {
		return false, errors.New("atomic session metadata update is unavailable")
	}
	return cas.SetSessionMetadataKeyIfJSONValue(
		ctx, sessionID, models.SessionMetaKeyLowDiskResume, expected, value,
	)
}

func (s *Service) clearLowDiskResumeRecord(ctx context.Context, sessionID string) {
	if sessionID == "" {
		return
	}
	s.cancelLowDiskResumeTimer(sessionID)
	record, _, exists, err := s.loadLowDiskResume(ctx, sessionID)
	if err != nil || !exists {
		return
	}
	cas, ok := s.repo.(lowDiskResumeMetadataCAS)
	if !ok {
		return
	}
	removed, err := cas.RemoveSessionMetadataKeyIfJSONValue(
		ctx, sessionID, models.SessionMetaKeyLowDiskResume, record,
	)
	if err != nil {
		s.logger.Warn("failed to clear low-disk continuation",
			zap.String("session_id", sessionID), zap.Error(err))
		return
	}
	if !removed {
		s.logger.Info("low-disk continuation changed before it could be cleared",
			zap.String("session_id", sessionID))
		return
	}
	if record != nil && record.QueueMessageID != "" && s.messageQueue != nil {
		if _, removeErr := s.messageQueue.RemoveEntryWithEntry(ctx, sessionID, record.QueueMessageID); removeErr != nil &&
			!errors.Is(removeErr, messagequeue.ErrEntryNotFound) {
			s.logger.Warn("failed to remove superseded low-disk continuation from the session queue",
				zap.String("session_id", sessionID), zap.Error(removeErr))
		}
	}
}

func (s *Service) clearLowDiskResumeAfterUserAction(ctx context.Context, sessionID string) {
	release := s.acquireLowDiskResumeAdmissionLock(sessionID)
	s.clearLowDiskResumeRecord(ctx, sessionID)
	release()
}

// WithUserQueueAdmission linearizes accepted user queue entries with any
// pending low-disk continuation. The record is cleared while the queue entry
// is known to be admitted and before a recovery timer can dispatch.
func (s *Service) WithUserQueueAdmission(
	ctx context.Context,
	sessionID string,
	admit func() error,
) error {
	if admit == nil {
		return errors.New("user queue admission callback is unavailable")
	}
	release := s.acquireLowDiskResumeAdmissionLock(sessionID)
	defer release()
	if err := admit(); err != nil {
		return err
	}
	s.clearLowDiskResumeRecord(ctx, sessionID)
	return nil
}

func lowDiskStorageForEvent(data watcher.AgentEventData) (*models.AgentErrorStorage, bool) {
	storage := models.NormalizeAgentErrorStorage(data.Storage)
	if storage != nil && qualifyingLowDiskReason(storage.Reason) {
		return storage, true
	}
	for _, cause := range data.Causes {
		if cause.Operation != models.AgentErrorCauseOperationDelivery ||
			cause.Code != models.AgentErrorCauseCodeDeliveryStorage {
			continue
		}
		storage = models.NormalizeAgentErrorStorage(cause.Storage)
		if storage != nil && qualifyingLowDiskReason(storage.Reason) {
			return storage, true
		}
	}
	return nil, false
}

func qualifyingLowDiskReason(reason string) bool {
	switch reason {
	case models.AgentStorageReasonDiskSpaceLow,
		models.AgentStorageReasonFilesystemFull,
		models.AgentStorageReasonDiskQuotaExceeded:
		return true
	default:
		return false
	}
}

// handleLowDiskStorageStop consumes a storage-owned terminal without allowing
// it to complete a workflow step. It records only eligible, settled delivery
// submissions; the interrupted prompt is never copied into the continuation.
func (s *Service) handleLowDiskStorageStop(
	ctx context.Context,
	data watcher.AgentEventData,
	session *models.TaskSession,
) (bool, error) {
	if !s.lowDiskStorageStopEligible(ctx, data, session) {
		return false, nil
	}
	taskID := data.TaskID
	if taskID == "" {
		taskID = session.TaskID
	}
	turnID := data.TurnID
	if turnID == "" {
		turnID, _ = s.peekActiveTurnID(ctx, data.SessionID)
	}
	data.TaskID = taskID
	data.TurnID = turnID
	if turnID != "" {
		if s.turnService != nil {
			if err := s.turnService.PatchTurnMetadata(ctx, data.SessionID, turnID, map[string]interface{}{
				models.TurnMetaKeyErrorTerminated: true,
			}); err != nil {
				return s.failLowDiskStorageSettlement(ctx, data, session, taskID, turnID,
					fmt.Errorf("mark low-disk turn error-terminated: %w", err))
			}
		}
		if err := s.settleManagedInputTurn(
			ctx, taskID, data.SessionID, turnID, data.AgentExecutionID,
			messagequeue.ManagedInputStateUncertain, "delivery_stopped_for_storage_pressure",
		); err != nil {
			return s.failLowDiskStorageSettlement(ctx, data, session, taskID, turnID,
				fmt.Errorf("settle low-disk managed input: %w", err))
		}
		completionCtx := withReplyDisposition(ctx, streams.ReplyDispositionExcluded)
		completionCtx = withWorkflowEffect(
			completionCtx, workflowEffectForCompletion(data, turnID),
		)
		if err := s.completeTurnForTaskSessionCheckedOwned(completionCtx, taskID, data.SessionID, turnID); err != nil {
			return s.failLowDiskStorageSettlement(ctx, data, session, taskID, turnID,
				fmt.Errorf("close low-disk interrupted turn: %w", err))
		}
		s.clearAcceptedQueuedDispatch(data.SessionID)
	}
	if err := s.settleLowDiskStopWorkflowOutcome(ctx, taskID, data, turnID); err != nil {
		return s.failLowDiskStorageSettlement(ctx, data, session, taskID, turnID,
			fmt.Errorf("settle low-disk terminal: %w", err))
	}

	releaseAdmission := s.acquireLowDiskResumeAdmissionLock(data.SessionID)
	persistErr := s.persistLowDiskResumeStop(ctx, data, session)
	releaseAdmission()
	if errors.Is(persistErr, errLowDiskResumeSuperseded) {
		return true, persistErr
	}
	if persistErr != nil {
		s.logger.Warn("low-disk terminal settled without a resumable continuation",
			zap.String("session_id", data.SessionID),
			zap.String("submission_id", data.DeliverySubmissionID), zap.Error(persistErr))
		noticeData := data
		noticeData.TaskID = taskID
		noticeData.TurnID = turnID
		s.recordLowDiskResumeManualRecoveryNotice(context.WithoutCancel(ctx), noticeData, turnID, false, false)
	}
	s.setSessionWaitingForInput(ctx, taskID, data.SessionID, session)
	return true, nil
}

func (s *Service) failLowDiskStorageSettlement(
	ctx context.Context,
	data watcher.AgentEventData,
	session *models.TaskSession,
	taskID, turnID string,
	cause error,
) (bool, error) {
	if s.isCancelInFlight(data.SessionID) {
		return true, errors.Join(errLowDiskResumeSuperseded, cause)
	}
	settlementCtx := context.WithoutCancel(ctx)
	s.logger.Warn("low-disk terminal settlement failed; automatic continuation withheld",
		zap.String("session_id", data.SessionID),
		zap.String("submission_id", data.DeliverySubmissionID),
		zap.String("turn_id", turnID), zap.Error(cause))
	s.setSessionWaitingForInput(settlementCtx, taskID, data.SessionID, session)
	noticeData := data
	noticeData.TaskID = taskID
	noticeData.TurnID = turnID
	retainedSettlementFailed := data.PromptFailureDisposition == streams.PromptFailureDispositionRetainRuntime
	s.recordLowDiskResumeManualRecoveryNotice(
		settlementCtx, noticeData, turnID, false, retainedSettlementFailed,
	)
	return true, cause
}

// drainQueuedAfterLowDiskStorageStop is for terminal handlers that already
// hold the session cancellation guard. Call the public promptable-session
// drain after releasing that guard.
func (s *Service) drainQueuedAfterLowDiskStorageStop(ctx context.Context, taskID, sessionID string) {
	if s.repo == nil || sessionID == "" {
		return
	}
	current, err := s.repo.GetTaskSession(context.WithoutCancel(ctx), sessionID)
	if err != nil || current == nil {
		return
	}
	s.drainQueuedBeforeWorkflowTransition(
		withoutWorkflowEffect(context.WithoutCancel(ctx)), taskID, sessionID, current,
	)
}

func (s *Service) settleLowDiskStopWorkflowOutcome(
	ctx context.Context,
	taskID string,
	data watcher.AgentEventData,
	turnID string,
) error {
	completionCtx := withWorkflowEffect(
		context.WithoutCancel(ctx), workflowEffectForCompletion(data, turnID),
	)
	completionCtx = withSettledDeliverySessionStateGuardHeld(completionCtx)
	completionCtx = withSettledDeliverySessionStateConvergenceSkipped(completionCtx)
	effect := workflowEffectFromContext(completionCtx)
	if err := s.recordNotRequiredDeliveryWorkflowOutcome(completionCtx, taskID, effect); err != nil {
		return err
	}
	return s.reconcileAgentDeliverySettlements(completionCtx, data.SessionID)
}

func (s *Service) lowDiskStorageStopEligible(
	ctx context.Context,
	data watcher.AgentEventData,
	session *models.TaskSession,
) bool {
	if _, lowDisk := lowDiskStorageForEvent(data); !lowDisk || session == nil || session.ID == "" ||
		data.SessionID != session.ID || session.TaskID == "" || session.IsPassthrough ||
		data.DynamicRouteAttempt || data.UserInitiated || data.OwnerKind == "run" ||
		data.DeliverySubmissionID == "" || data.DeliveryStreamID == "" || data.DeliveryIncarnationID == "" ||
		data.DeliveryHarnessGeneration == 0 || data.DeliverySequence == 0 || data.AgentExecutionID == "" ||
		s.repo == nil || s.messageQueue == nil {
		return false
	}
	if data.DeliveryOutcome != string(models.DeliverySubmissionCancelled) &&
		data.DeliveryOutcome != string(models.DeliverySubmissionFailed) {
		return false
	}
	if data.TaskID != "" && data.TaskID != session.TaskID {
		return false
	}
	if s.isCancelInFlight(session.ID) {
		return false
	}
	task, err := s.repo.GetTask(ctx, session.TaskID)
	return err == nil && task != nil && task.ID == session.TaskID && task.ArchivedAt == nil &&
		!task.IsFromOffice && !models.IsAutomationTaskOrigin(task.Origin)
}

func (s *Service) persistLowDiskResumeStop(
	ctx context.Context,
	data watcher.AgentEventData,
	session *models.TaskSession,
) error {
	storage, lowDisk := lowDiskStorageForEvent(data)
	if !lowDisk {
		return errors.New("low-disk terminal is no longer eligible for automatic continuation")
	}
	if !s.lowDiskStorageStopEligible(ctx, data, session) {
		if session != nil && s.isCancelInFlight(session.ID) {
			return errLowDiskResumeSuperseded
		}
		return errors.New("low-disk terminal is no longer eligible for automatic continuation")
	}
	task, err := s.repo.GetTask(ctx, session.TaskID)
	if err != nil || task == nil || task.ArchivedAt != nil || task.IsFromOffice ||
		models.IsAutomationTaskOrigin(task.Origin) || task.ID != session.TaskID {
		return errors.New("task is unavailable for low-disk continuation")
	}
	identity, err := s.resolveQueueIdentityForSession(ctx, session)
	if err != nil || identity.TaskID != task.ID {
		if err == nil {
			err = errors.New("queue identity does not match the low-disk task")
		}
		return fmt.Errorf("resolve low-disk continuation queue identity: %w", err)
	}
	status, err := s.messageQueue.Snapshot(ctx, identity)
	if err != nil {
		return fmt.Errorf("inspect session queue before low-disk continuation: %w", err)
	}
	for i := range status.Entries {
		if isUserQueuedEntry(status.Entries[i]) {
			return nil
		}
	}
	deliveries, ok := s.repo.(repository.AgentDeliveryRepository)
	if !ok {
		return errors.New("agent delivery repository is unavailable for low-disk continuation")
	}
	submission, err := deliveries.GetAgentDeliverySubmission(ctx, data.DeliverySubmissionID)
	if err != nil || submission == nil || submission.SessionID != session.ID || submission.FullySettledAt == nil ||
		(submission.State != models.DeliverySubmissionFailed && submission.State != models.DeliverySubmissionCancelled) {
		if err == nil {
			err = errors.New("low-disk terminal submission is not fully settled")
		}
		return fmt.Errorf("load settled low-disk terminal submission: %w", err)
	}
	current, raw, exists, err := s.loadLowDiskResume(ctx, session.ID)
	if err != nil {
		return fmt.Errorf("load pending low-disk continuation: %w", err)
	}
	if current != nil && current.SubmissionID == data.DeliverySubmissionID {
		return nil
	}
	resumeCount := 0
	if exists && current != nil {
		resumeCount = current.ResumeCount
	}
	record := models.LowDiskResumeRecord{
		SubmissionID:   data.DeliverySubmissionID,
		ExecutionID:    data.AgentExecutionID,
		WorkflowStepID: task.WorkflowStepID,
		StorageReason:  storage.Reason,
		ResumeCount:    resumeCount,
		DispatchState:  models.LowDiskResumeWaiting,
	}
	if resumeCount >= lowDiskResumeMaxCount {
		record.ResumeCount = lowDiskResumeMaxCount
	}
	var updated bool
	if exists {
		updated, err = s.setLowDiskResumeValueIfCurrent(ctx, session.ID, raw, record)
	} else if cas, hasCAS := s.repo.(lowDiskResumeMetadataCAS); hasCAS {
		updated, err = cas.SetSessionMetadataKeyIfAbsent(
			ctx, session.ID, models.SessionMetaKeyLowDiskResume, record,
		)
	} else {
		err = errors.New("atomic session metadata update is unavailable")
	}
	if err != nil || !updated {
		if err != nil {
			s.logger.Warn("failed to record low-disk continuation",
				zap.String("session_id", session.ID),
				zap.String("submission_id", data.DeliverySubmissionID), zap.Error(err))
		} else {
			s.logger.Info("low-disk continuation record was superseded before it could be stored",
				zap.String("session_id", session.ID),
				zap.String("submission_id", data.DeliverySubmissionID))
		}
		if err == nil {
			err = errors.New("low-disk continuation record changed before it could be stored")
		}
		return fmt.Errorf("store low-disk continuation record: %w", err)
	}
	s.logger.Info("recorded low-disk continuation",
		zap.String("session_id", session.ID),
		zap.String("submission_id", data.DeliverySubmissionID),
		zap.String("storage_reason", storage.Reason),
		zap.Int("resume_count", record.ResumeCount))
	if record.ResumeCount >= lowDiskResumeMaxCount {
		s.recordLowDiskResumeManualRecoveryNotice(ctx, data, data.TurnID, true, false)
	}
	s.observeLowDiskResumeStorageChanged(ctx, session.ID)
	return nil
}

func (s *Service) recordLowDiskResumeManualRecoveryNotice(
	ctx context.Context,
	data watcher.AgentEventData,
	turnID string,
	exhausted bool,
	retainedSettlementFailed bool,
) {
	if s.messageCreator == nil || data.SessionID == "" || data.DeliverySubmissionID == "" {
		return
	}
	content := lowDiskResumeUnavailableNotice
	kind := "low_disk_resume_unavailable"
	if exhausted {
		content = lowDiskResumeLimitNotice
		kind = "low_disk_resume_limit_reached"
	} else if retainedSettlementFailed {
		content = lowDiskResumeRetainedNotice
		kind = "low_disk_resume_retained_settlement_failed"
	}
	messageID := uuid.NewSHA1(uuid.NameSpaceOID, []byte(
		kind+":"+data.SessionID+":"+data.DeliverySubmissionID,
	)).String()
	storageReason := ""
	if storage, ok := lowDiskStorageForEvent(data); ok {
		storageReason = storage.Reason
	}
	metadata := map[string]interface{}{
		"kind":           kind,
		"submission_id":  data.DeliverySubmissionID,
		"storage_reason": storageReason,
	}
	if err := s.messageCreator.CreateSessionMessageIdempotent(
		ctx, messageID, data.TaskID, content, data.SessionID,
		string(v1.MessageTypeStatus), turnID, metadata, false,
	); err != nil {
		s.logger.Warn("failed to record manual recovery notice for low-disk terminal",
			zap.String("session_id", data.SessionID), zap.String("submission_id", data.DeliverySubmissionID),
			zap.Error(err))
	}
}

func (s *Service) clearLowDiskResumeForTaskStep(ctx context.Context, taskID, previousStepID string) {
	if taskID == "" || previousStepID == "" || s.repo == nil {
		return
	}
	sessions, err := s.repo.ListActiveTaskSessionsByTaskID(ctx, taskID)
	if err != nil {
		s.logger.Warn("failed to load sessions after workflow step change",
			zap.String("task_id", taskID), zap.Error(err))
		return
	}
	for _, session := range sessions {
		if session == nil {
			continue
		}
		if record, ok := models.LoadLowDiskResumeRecord(session.Metadata); ok && record.WorkflowStepID == previousStepID {
			s.clearLowDiskResumeAfterUserAction(ctx, session.ID)
		}
	}
}

func (s *Service) clearLowDiskResumeAfterNormalCompletion(ctx context.Context, sessionID string) {
	release := s.acquireLowDiskResumeAdmissionLock(sessionID)
	s.clearLowDiskResumeRecord(ctx, sessionID)
	release()
}
