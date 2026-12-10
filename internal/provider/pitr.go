// Copyright (C) 2026 The OpenEverest Contributors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package provider

import (
	"context"
	"fmt"
	"sort"
	"time"

	medusaapi "github.com/k8ssandra/k8ssandra-operator/apis/medusa/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	backupv1alpha1 "github.com/openeverest/openeverest/v2/api/backup/v1alpha1"
	corev1alpha1 "github.com/openeverest/openeverest/v2/api/core/v1alpha1"
	"github.com/openeverest/openeverest/v2/provider-runtime/controller"
)

const (
	pitrReasonWindowAvailable = "WindowAvailable"
	pitrReasonNoBackup        = "NoRestorableBackup"
)

var _ controller.InstanceBackupStatusReporter = (*Provider)(nil)

func medusaPITR(c *controller.Context) *medusaapi.PitrConfig {
	backupCfg := c.Instance().Spec.Backup
	if backupCfg == nil {
		return nil
	}
	for i := range backupCfg.Storages {
		pitr := backupCfg.Storages[i].PITR
		if pitr != nil && pitr.Enabled {
			return &medusaapi.PitrConfig{Enabled: true}
		}
	}
	return nil
}

func markPITRBackup(c *controller.Context, job *medusaapi.MedusaBackupJob) bool {
	changed := false
	if job.Labels == nil {
		job.Labels = map[string]string{}
		changed = true
	}
	if job.Labels[controller.InstanceLabel] != c.Name() {
		job.Labels[controller.InstanceLabel] = c.Name()
		changed = true
	}
	if job.Labels[scheduleInstanceLabel] != c.Name() {
		job.Labels[scheduleInstanceLabel] = c.Name()
		changed = true
	}
	if medusaPITR(c) != nil && job.Labels[pitrBackupLabel] != "true" {
		job.Labels[pitrBackupLabel] = "true"
		changed = true
	}
	return changed
}

func resolvePITRTarget(
	c *controller.Context,
	restore *backupv1alpha1.Restore,
) (string, *controller.RestoreExecutionStatus, error) {
	pitr := restore.Spec.DataSource.PointInTime
	if pitr == nil {
		return "", &controller.RestoreExecutionStatus{
			State:   backupv1alpha1.RestoreStateFailed,
			Message: "Restore dataSource.pointInTime is required when type is \"PointInTime\"",
		}, nil
	}
	if ref := pitr.Source.InstanceRef; ref != nil && ref.Name != "" && ref.Name != restore.Spec.InstanceRef.Name {
		return "", &controller.RestoreExecutionStatus{
			State:   backupv1alpha1.RestoreStateFailed,
			Message: "Medusa PITR currently supports only the target Instance's own backup stream",
		}, nil
	}
	if !storagePITREnabled(c, pitr.Source.StorageRef.Name) {
		return "", &controller.RestoreExecutionStatus{
			State:   backupv1alpha1.RestoreStateFailed,
			Message: fmt.Sprintf("storage %q is not PITR-enabled on Instance %q", pitr.Source.StorageRef.Name, restore.Spec.InstanceRef.Name),
		}, nil
	}

	if pitr.RecoveryTarget == backupv1alpha1.RecoveryTargetDate {
		if pitr.Date == nil {
			return "", &controller.RestoreExecutionStatus{
				State:   backupv1alpha1.RestoreStateFailed,
				Message: "Restore dataSource.pointInTime.date is required when recoveryTarget is \"date\"",
			}, nil
		}
		return pitr.Date.UTC().Format(time.RFC3339Nano), nil, nil
	}

	status, err := pitrStatus(c)
	if err != nil {
		return "", nil, err
	}
	if status.State != corev1alpha1.PITRStateAvailable || status.LatestRestorableTime == nil {
		return "", &controller.RestoreExecutionStatus{
			State:   backupv1alpha1.RestoreStatePending,
			Message: status.Message,
		}, nil
	}
	return status.LatestRestorableTime.UTC().Format(time.RFC3339Nano), nil, nil
}

func storagePITREnabled(c *controller.Context, storageName string) bool {
	backupCfg := c.Instance().Spec.Backup
	if backupCfg == nil {
		return false
	}
	for i := range backupCfg.Storages {
		storage := &backupCfg.Storages[i]
		if storage.StorageRef.Name == storageName && storage.PITR != nil && storage.PITR.Enabled {
			return true
		}
	}
	return false
}

// BackupStorageStatuses reports a deliberately conservative PITR window: from
// the completion of the oldest successful PITR-labeled backup through the
// completion of the latest one. It never guesses how far commitlog archiving
// has advanced after the most recent base backup.
func (p *Provider) BackupStorageStatuses(c *controller.Context) ([]corev1alpha1.InstanceBackupStorageStatus, error) {
	backupCfg := c.Instance().Spec.Backup
	if backupCfg == nil || !backupCfg.Enabled {
		return nil, nil
	}

	status, err := pitrStatus(c)
	if err != nil {
		return nil, err
	}
	out := make([]corev1alpha1.InstanceBackupStorageStatus, 0, len(backupCfg.Storages))
	for i := range backupCfg.Storages {
		storage := &backupCfg.Storages[i]
		entry := corev1alpha1.InstanceBackupStorageStatus{Name: storage.StorageRef.Name}
		if storage.PITR != nil && storage.PITR.Enabled {
			entry.PITR = status.DeepCopy()
		}
		out = append(out, entry)
	}
	return out, nil
}

func pitrStatus(c *controller.Context) (*corev1alpha1.InstanceBackupStoragePITRStatus, error) {
	dcName, err := datacenterNameFor(c)
	if err != nil {
		return nil, err
	}
	jobs := &medusaapi.MedusaBackupJobList{}
	if err := c.List(jobs,
		client.MatchingLabels{
			controller.InstanceLabel: c.Name(),
			pitrBackupLabel:          "true",
		},
	); err != nil {
		return nil, fmt.Errorf("list PITR MedusaBackupJobs: %w", err)
	}

	finished := make([]metav1.Time, 0, len(jobs.Items))
	for i := range jobs.Items {
		job := &jobs.Items[i]
		if job.Spec.CassandraDatacenter != dcName ||
			len(job.Status.Failed) != 0 ||
			job.Status.FinishTime.IsZero() {
			continue
		}
		finished = append(finished, job.Status.FinishTime)
	}
	if len(finished) == 0 {
		return &corev1alpha1.InstanceBackupStoragePITRStatus{
			State:   corev1alpha1.PITRStateUnavailable,
			Reason:  pitrReasonNoBackup,
			Message: "No completed PITR-capable backup is available yet",
		}, nil
	}
	sort.Slice(finished, func(i, j int) bool { return finished[i].Before(&finished[j]) })
	earliest, latest := finished[0].DeepCopy(), finished[len(finished)-1].DeepCopy()
	return &corev1alpha1.InstanceBackupStoragePITRStatus{
		EarliestRestorableTime: earliest,
		LatestRestorableTime:   latest,
		State:                  corev1alpha1.PITRStateAvailable,
		Reason:                 pitrReasonWindowAvailable,
		Message:                "Window is reported through the latest completed PITR-capable backup",
	}, nil
}

// enqueuePITRBackupInstance refreshes the recovery window as a Medusa backup
// starts or finishes. Scheduled and on-demand jobs receive the instance label
// during SyncBackup.
func enqueuePITRBackupInstance(_ context.Context, obj client.Object) []reconcile.Request {
	job, ok := obj.(*medusaapi.MedusaBackupJob)
	if !ok || job.Labels[pitrBackupLabel] != "true" {
		return nil
	}
	name := job.Labels[controller.InstanceLabel]
	if name == "" {
		return nil
	}
	return []reconcile.Request{{NamespacedName: client.ObjectKey{Namespace: job.Namespace, Name: name}}}
}
