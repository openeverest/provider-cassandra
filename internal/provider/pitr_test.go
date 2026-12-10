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
	"testing"
	"time"

	medusaapi "github.com/k8ssandra/k8ssandra-operator/apis/medusa/v1alpha1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	backupv1alpha1 "github.com/openeverest/openeverest/v2/api/backup/v1alpha1"
	commonv1alpha1 "github.com/openeverest/openeverest/v2/api/common/v1alpha1"
	corev1alpha1 "github.com/openeverest/openeverest/v2/api/core/v1alpha1"
	"github.com/openeverest/openeverest/v2/provider-runtime/controller"
)

func pitrInstance() *corev1alpha1.Instance {
	instance := uidBackupInstance([]corev1alpha1.InstanceBackupSchedule{{
		Name: "daily", Enabled: true, Cron: "0 2 * * *",
	}})
	instance.Spec.Backup.Storages[0].PITR = &corev1alpha1.InstanceBackupStoragePITR{Enabled: true}
	return instance
}

func TestBuildMedusaPITR(t *testing.T) {
	t.Parallel()

	t.Run("enables commitlog archiving", func(t *testing.T) {
		t.Parallel()
		c := fakeClientContext(pitrInstance(), backupStorage(minioParameters, nil), storageCredentials())

		medusa, held, err := buildMedusa(c)
		require.NoError(t, err)
		assert.False(t, held)
		require.NotNil(t, medusa)
		assert.Equal(t, &medusaapi.PitrConfig{Enabled: true}, medusa.Pitr)
	})

	t.Run("omits the PITR block when archiving is disabled", func(t *testing.T) {
		t.Parallel()
		c := fakeClientContext(uidBackupInstance(nil), backupStorage(minioParameters, nil), storageCredentials())

		medusa, _, err := buildMedusa(c)
		require.NoError(t, err)
		require.NotNil(t, medusa)
		assert.Nil(t, medusa.Pitr)
	})
}

func TestMarkPITRBackup(t *testing.T) {
	t.Parallel()

	job := &medusaapi.MedusaBackupJob{}
	c := fakeClientContext(pitrInstance())

	assert.True(t, markPITRBackup(c, job))
	assert.Equal(t, c.Name(), job.Labels[controller.InstanceLabel])
	assert.Equal(t, c.Name(), job.Labels[scheduleInstanceLabel])
	assert.Equal(t, "true", job.Labels[pitrBackupLabel])
	assert.False(t, markPITRBackup(c, job))
}

func TestPITRStatus(t *testing.T) {
	t.Parallel()

	instance := pitrInstance()
	dcName := resolveDatacenterName(instance.Name, nil)
	first := metav1.NewTime(time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC))
	second := metav1.NewTime(time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC))
	job := func(name string, finished metav1.Time) *medusaapi.MedusaBackupJob {
		return &medusaapi.MedusaBackupJob{
			ObjectMeta: metav1.ObjectMeta{
				Name:      name,
				Namespace: instance.Namespace,
				Labels: map[string]string{
					controller.InstanceLabel: instance.Name,
					pitrBackupLabel:          "true",
				},
			},
			Spec:   medusaapi.MedusaBackupJobSpec{CassandraDatacenter: dcName},
			Status: medusaapi.MedusaBackupJobStatus{FinishTime: finished},
		}
	}

	t.Run("reports completed PITR-capable backups only", func(t *testing.T) {
		t.Parallel()
		failed := job("failed", second)
		failed.Status.Failed = []string{"node-1"}
		otherDC := job("other-dc", second)
		otherDC.Spec.CassandraDatacenter = "dc-other"
		prePITR := job("pre-pitr", second)
		delete(prePITR.Labels, pitrBackupLabel)

		c := fakeClientContext(instance,
			job("newer", second),
			job("older", first),
			failed,
			otherDC,
			prePITR,
		)
		statuses, err := New().BackupStorageStatuses(c)
		require.NoError(t, err)
		require.Len(t, statuses, 1)
		require.NotNil(t, statuses[0].PITR)
		assert.Equal(t, corev1alpha1.PITRStateAvailable, statuses[0].PITR.State)
		assert.True(t, first.Equal(statuses[0].PITR.EarliestRestorableTime))
		assert.True(t, second.Equal(statuses[0].PITR.LatestRestorableTime))
	})

	t.Run("is unavailable before a PITR-capable backup completes", func(t *testing.T) {
		t.Parallel()
		statuses, err := New().BackupStorageStatuses(fakeClientContext(instance))
		require.NoError(t, err)
		require.Len(t, statuses, 1)
		require.NotNil(t, statuses[0].PITR)
		assert.Equal(t, corev1alpha1.PITRStateUnavailable, statuses[0].PITR.State)
		assert.Equal(t, pitrReasonNoBackup, statuses[0].PITR.Reason)
	})
}

func TestResolvePITRTarget(t *testing.T) {
	t.Parallel()

	date := metav1.NewTime(time.Date(2026, 12, 5, 12, 30, 15, 123000000, time.UTC))
	restore := &backupv1alpha1.Restore{
		Spec: backupv1alpha1.RestoreSpec{
			InstanceRef: commonv1alpha1.ObjectRef{Name: "test-instance"},
			DataSource: backupv1alpha1.DataSource{
				Type: backupv1alpha1.DataSourceTypePointInTime,
				PointInTime: &backupv1alpha1.DataSourcePointInTime{
					Source: backupv1alpha1.StreamSource{
						StorageRef: commonv1alpha1.ObjectRef{Name: "my-storage"},
					},
					RecoveryTarget: backupv1alpha1.RecoveryTargetDate,
					Date:           &date,
				},
			},
		},
	}

	t.Run("normalizes an explicit date to RFC3339 UTC", func(t *testing.T) {
		t.Parallel()
		target, pending, err := resolvePITRTarget(fakeClientContext(pitrInstance()), restore.DeepCopy())
		require.NoError(t, err)
		assert.Nil(t, pending)
		assert.Equal(t, "2026-12-05T12:30:15.123Z", target)
	})

	t.Run("resolves latest to the conservative end of the reported window", func(t *testing.T) {
		t.Parallel()
		latest := metav1.NewTime(date.Add(-time.Hour))
		instance := pitrInstance()
		job := &medusaapi.MedusaBackupJob{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "eligible",
				Namespace: instance.Namespace,
				Labels: map[string]string{
					controller.InstanceLabel: instance.Name,
					pitrBackupLabel:          "true",
				},
			},
			Spec:   medusaapi.MedusaBackupJobSpec{CassandraDatacenter: resolveDatacenterName(instance.Name, nil)},
			Status: medusaapi.MedusaBackupJobStatus{FinishTime: latest},
		}
		latestRestore := restore.DeepCopy()
		latestRestore.Spec.DataSource.PointInTime.RecoveryTarget = backupv1alpha1.RecoveryTargetLatest
		latestRestore.Spec.DataSource.PointInTime.Date = nil

		target, pending, err := resolvePITRTarget(fakeClientContext(instance, job), latestRestore)
		require.NoError(t, err)
		assert.Nil(t, pending)
		assert.Equal(t, "2026-12-05T11:30:15Z", target)
	})

	t.Run("rejects a foreign backup stream", func(t *testing.T) {
		t.Parallel()
		foreign := restore.DeepCopy()
		foreign.Spec.DataSource.PointInTime.Source.InstanceRef = &commonv1alpha1.ObjectRef{Name: "other-instance"}

		_, pending, err := resolvePITRTarget(fakeClientContext(pitrInstance()), foreign)
		require.NoError(t, err)
		require.NotNil(t, pending)
		assert.Equal(t, backupv1alpha1.RestoreStateFailed, pending.State)
	})
}

func TestSyncRestorePITR(t *testing.T) {
	t.Parallel()

	date := metav1.NewTime(time.Date(2026, 12, 5, 12, 30, 0, 0, time.UTC))
	restore := &backupv1alpha1.Restore{
		ObjectMeta: metav1.ObjectMeta{Name: "restore-pitr", Namespace: "default"},
		Spec: backupv1alpha1.RestoreSpec{
			InstanceRef: commonv1alpha1.ObjectRef{Name: "test-instance"},
			DataSource: backupv1alpha1.DataSource{
				Type: backupv1alpha1.DataSourceTypePointInTime,
				PointInTime: &backupv1alpha1.DataSourcePointInTime{
					Source:         backupv1alpha1.StreamSource{StorageRef: commonv1alpha1.ObjectRef{Name: "my-storage"}},
					RecoveryTarget: backupv1alpha1.RecoveryTargetDate,
					Date:           &date,
				},
			},
		},
	}
	c := fakeClientContext(pitrInstance())

	exec, err := New().SyncRestore(c, restore)
	require.NoError(t, err)
	assert.Equal(t, backupv1alpha1.RestoreStatePending, exec.State)
	job := &medusaapi.MedusaRestoreJob{}
	require.NoError(t, c.Get(job, restore.Name))
	assert.Empty(t, job.Spec.Backup)
	assert.Equal(t, "2026-12-05T12:30:00Z", job.Spec.TargetTimestamp)
	assert.Equal(t, resolveDatacenterName("test-instance", nil), job.Spec.CassandraDatacenter)

	// Once a latest restore has selected a timestamp, later backups must not
	// mutate the operator's immutable restore spec.
	restore.Spec.DataSource.PointInTime.RecoveryTarget = backupv1alpha1.RecoveryTargetLatest
	restore.Spec.DataSource.PointInTime.Date = nil
	_, err = New().SyncRestore(c, restore)
	require.NoError(t, err)
	job = &medusaapi.MedusaRestoreJob{}
	require.NoError(t, c.Get(job, restore.Name))
	assert.Equal(t, "2026-12-05T12:30:00Z", job.Spec.TargetTimestamp)

	// 1.35 writes a message for a possibly stuck replay before the job is
	// terminal. It is a warning, not a failed restore.
	job.Status.StartTime = metav1.Now()
	job.Status.Message = "the PITR restore may be stuck"
	require.NoError(t, c.Client().Update(c.Context(), job))
	exec, err = New().SyncRestore(c, restore)
	require.NoError(t, err)
	assert.Equal(t, backupv1alpha1.RestoreStateRunning, exec.State)
	assert.Equal(t, job.Status.Message, exec.Message)

	job = &medusaapi.MedusaRestoreJob{}
	require.NoError(t, c.Get(job, restore.Name))
	job.Status.FinishTime = metav1.Now()
	job.Status.Message = "terminal failure"
	require.NoError(t, c.Client().Update(c.Context(), job))
	exec, err = New().SyncRestore(c, restore)
	require.NoError(t, err)
	assert.Equal(t, backupv1alpha1.RestoreStateFailed, exec.State)
	assert.NotNil(t, exec.CompletedAt)
}

func TestEnqueuePITRBackupInstance(t *testing.T) {
	t.Parallel()

	job := &medusaapi.MedusaBackupJob{ObjectMeta: metav1.ObjectMeta{
		Name:      "backup-1",
		Namespace: "default",
		Labels: map[string]string{
			controller.InstanceLabel: "test-instance",
			pitrBackupLabel:          "true",
		},
	}}
	assert.Equal(t, []reconcile.Request{{
		NamespacedName: client.ObjectKey{Namespace: "default", Name: "test-instance"},
	}}, enqueuePITRBackupInstance(t.Context(), job))

	delete(job.Labels, pitrBackupLabel)
	assert.Empty(t, enqueuePITRBackupInstance(t.Context(), job))
}
