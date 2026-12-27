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
	"fmt"

	cassdcapi "github.com/k8ssandra/cass-operator/apis/cassandra/v1beta1"
	k8ssandraapi "github.com/k8ssandra/k8ssandra-operator/apis/k8ssandra/v1alpha1"
	medusaapi "github.com/k8ssandra/k8ssandra-operator/apis/medusa/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	backupv1alpha1 "github.com/openeverest/openeverest/api/v2/backup/v1alpha1"
	commonv1alpha1 "github.com/openeverest/openeverest/api/v2/common/v1alpha1"
	s3class "github.com/openeverest/openeverest/backupstorageclasses/v2/s3"
	"github.com/openeverest/openeverest/provider-runtime/v2/controller"

	"github.com/openeverest/provider-cassandra/definition/backupclasses"
	"github.com/openeverest/provider-cassandra/internal/common"
	"github.com/openeverest/provider-cassandra/internal/openeverestcompat"
)

// Compile-time interface checks.
var _ controller.BackupProvider = (*Provider)(nil)
var _ controller.BackupWatcher = (*Provider)(nil)
var _ controller.RestoreWatcher = (*Provider)(nil)
var _ controller.BackupPathStyleProvider = (*Provider)(nil)

const (
	// medusaCredentialsKey is the Secret key k8ssandra-operator mounts as
	// Medusa's AWS credentials file (/etc/medusa-secrets/credentials).
	medusaCredentialsKey = "credentials"

	// backupClassName is the BackupClass the provider ships, defined in
	// definition/backupclasses.
	backupClassName = "medusa"

	// pitrBackupLabel marks jobs that started while commitlog archiving was
	// enabled. K8ssandra-operator does not propagate that fact to MedusaBackup
	// objects, so this label keeps pre-PITR backups out of the reported window.
	pitrBackupLabel = "cassandra.providers.openeverest.io/pitr"
)

// buildMedusa configures Medusa on the cluster from the Instance's backup
// storage, or returns nil when backups are disabled so the cluster is created
// without a Medusa container. held is true when the storage must not be
// rendered: the cluster then keeps the Medusa configuration it has, if any.
func buildMedusa(c *controller.Context) (medusa *medusaapi.MedusaClusterTemplate, held bool, err error) {
	backupCfg := c.Instance().Spec.Backup
	if backupCfg == nil || !backupCfg.Enabled || len(backupCfg.Storages) == 0 {
		return nil, false, nil
	}

	retention, err := maxRetentionCopies(backupCfg.Storages[0].Schedules)
	if err != nil {
		return nil, false, err
	}

	storages, err := c.BackupStorages()
	if err != nil {
		return nil, false, err
	}
	s := storages[0]
	if s.Apply() {
		storage, creds, err := medusaStorage(c, s)
		if err == nil {
			if storage.StorageSecretRef.Name, err = syncMedusaCredentials(c, creds); err != nil {
				return nil, false, err
			}
			storage.MaxBackupCount = int(retention)
			return &medusaapi.MedusaClusterTemplate{
				StorageProperties: storage,
				Pitr:              medusaPITR(c),
			}, false, nil
		}
		c.RejectBackupStorage(s.Name(), err)
	}

	live := &k8ssandraapi.K8ssandraCluster{}
	if err := c.Get(live, c.Name()); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, true, nil
		}
		return nil, false, fmt.Errorf("get K8ssandraCluster %s: %w", c.Name(), err)
	}
	return live.Spec.Medusa, true, nil
}

// medusaStorage renders a backup storage into Medusa's storage properties,
// and returns the credentials Medusa must be given.
func medusaStorage(c *controller.Context, s controller.ResolvedBackupStorage) (medusaapi.Storage, s3class.Credentials, error) {
	s3, creds, err := openeverestcompat.BackupStorageS3(c, s.Storage)
	if err != nil {
		return medusaapi.Storage{}, s3class.Credentials{}, err
	}
	endpoint, err := s3.Endpoint()
	if err != nil {
		return medusaapi.Storage{}, s3class.Credentials{}, err
	}
	tls, err := c.BackupStorageTLS(s.Storage, backupclasses.TLSSupport(backupClassName, s3class.ClassName))
	if err != nil {
		return medusaapi.Storage{}, s3class.Credentials{}, err
	}

	storageProvider := "s3_compatible"
	switch s3.EffectiveImplementation() {
	case s3class.ImplementationAWS:
		storageProvider = "s3"
	case s3class.ImplementationCeph:
		storageProvider = "s3_rgw"
	}

	return medusaapi.Storage{
		StorageProvider: storageProvider,
		BucketName:      s.Storage.Spec.Location.ObjectStore.Bucket,
		Prefix:          medusaPrefix(s.Path),
		Region:          s3.Region,
		Host:            endpoint.Host,
		Port:            endpoint.Port,
		Secure:          endpoint.Secure,
		SslVerify:       !tls.InsecureSkipVerify,
	}, creds, nil
}

// BackupPathStyle lays the backup path of every storage entry out flat, as
// one folder at the root of the bucket, because Medusa cannot write under a
// nested path. The runtime then hands Sync that folder as
// ResolvedBackupStorage.Path and records it, in the Instance status and in
// Backup.status.path, as where the backups are.
func (p *Provider) BackupPathStyle() backupv1alpha1.BackupPathStyle {
	return backupv1alpha1.BackupPathFlat
}

// medusaPrefix flattens path, the directory the runtime assigns to a storage
// entry, into the single folder Medusa writes under. Medusa refuses a prefix
// containing "/" and parses object keys assuming the prefix is one segment,
// so it cannot write under a nested path. "_" cannot occur in a namespace,
// instance, UID or BackupStorage name, so distinct entries keep distinct
// prefixes even when the storage's own prefix contains "_". The runtime
// already lays the path out flat for this provider (BackupPathStyle), so
// this changes nothing there; it keeps the prefix valid for a Context the
// runtime did not set the style on.
func medusaPrefix(path string) string {
	return backupv1alpha1.BackupPathFlat.Apply(path)
}

// syncMedusaCredentials renders the BackupStorage's key pair into the AWS
// credentials file format Medusa reads, and returns the name of the Secret
// holding it. The BackupStorage Secret itself can't be mounted directly: it
// carries AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY, while Medusa expects a
// single "credentials" file.
func syncMedusaCredentials(c *controller.Context, creds s3class.Credentials) (string, error) {
	name := c.Name() + "-medusa-storage"
	secret := &corev1.Secret{ObjectMeta: c.ObjectMeta(name)}
	secret.Data = map[string][]byte{
		medusaCredentialsKey: fmt.Appendf(nil, "[default]\naws_access_key_id = %s\naws_secret_access_key = %s\n",
			creds.AccessKeyID, creds.SecretAccessKey),
	}
	if err := c.Apply(secret); err != nil {
		return "", fmt.Errorf("apply Medusa credentials Secret %s: %w", name, err)
	}
	return name, nil
}

// SyncBackup creates or updates the MedusaBackupJob for a Backup CR and maps
// its status to an OpenEverest backup execution status. Backups mirrored from
// a schedule's cron trigger (see Mirror) are dispatched to syncScheduledRun,
// since their MedusaBackupJob already exists, created by k8ssandra-operator's
// own scheduler rather than by this method.
func (p *Provider) SyncBackup(c *controller.Context, backup *backupv1alpha1.Backup) (controller.BackupExecutionStatus, error) {
	if backup.Spec.ScheduleName != "" {
		return syncScheduledRun(c, backup)
	}

	dcName, err := datacenterNameFor(c)
	if err != nil {
		return controller.BackupExecutionStatus{}, err
	}

	job := &medusaapi.MedusaBackupJob{
		ObjectMeta: c.ObjectMeta(backup.Name),
	}
	if err := c.Get(job, job.Name); apierrors.IsNotFound(err) {
		waiting, err := backupBlocker(c)
		if err != nil {
			return controller.BackupExecutionStatus{}, err
		}
		if waiting != "" {
			return controller.BackupExecutionStatus{State: backupv1alpha1.BackupStatePending, Message: waiting}, nil
		}
	} else if err != nil {
		return controller.BackupExecutionStatus{}, fmt.Errorf("get MedusaBackupJob %s: %w", job.Name, err)
	}
	if _, err := controllerutil.CreateOrUpdate(c.Context(), c.Client(), job, func() error {
		job.Spec.CassandraDatacenter = dcName
		markPITRBackup(c, job)
		return controllerutil.SetControllerReference(backup, job, c.Client().Scheme())
	}); err != nil {
		return controller.BackupExecutionStatus{}, err
	}

	return mapBackupJobStatus(job), nil
}

const (
	// medusaContainer is the name k8ssandra-operator gives the Medusa sidecar.
	medusaContainer = "medusa"

	messageBackupWaitsForCluster = "Waiting for the Cassandra cluster to finish applying changes before starting the backup"
	messageBackupWaitsForMedusa  = "Waiting for Medusa to become ready on every Cassandra node before starting the backup"
)

// backupBlocker returns why the cluster cannot take a backup yet, or "" when
// it can. k8ssandra-operator starts a MedusaBackupJob as soon as every pod
// spec carries the Medusa container, and never retries one that failed.
// Enabling backups rolls the pods to add that container, and cass-operator
// creates Medusa's CQL role only once the rollout ends, so a job started
// during it fails on every node: the sidecar is not listening yet, or cannot
// log in to Cassandra.
func backupBlocker(c *controller.Context) (string, error) {
	kc := &k8ssandraapi.K8ssandraCluster{}
	if err := c.Get(kc, c.Name()); err != nil {
		if apierrors.IsNotFound(err) {
			return messageBackupWaitsForCluster, nil
		}
		return "", fmt.Errorf("get K8ssandraCluster %s: %w", c.Name(), err)
	}
	if kc.Spec.Medusa == nil {
		return messageBackupWaitsForMedusa, nil
	}
	if !cassandraInitialized(kc) || kc.Status.ObservedGeneration < kc.Generation {
		return messageBackupWaitsForCluster, nil
	}
	// cass-operator reports the datacenter Ready, and clears Updating, only
	// after it has created the users, Medusa's included.
	for _, dc := range kc.Status.Datacenters {
		if dc.Cassandra == nil ||
			dc.Cassandra.CassandraOperatorProgress != cassdcapi.ProgressReady ||
			dc.Cassandra.GetConditionStatus(cassdcapi.DatacenterUpdating) == corev1.ConditionTrue {
			return messageBackupWaitsForCluster, nil
		}
	}

	pods := &corev1.PodList{}
	if err := c.Client().List(c.Context(), pods,
		client.InNamespace(c.Namespace()),
		client.MatchingLabels{
			controller.InstanceLabel:  c.Name(),
			controller.ComponentLabel: common.ComponentEngine,
		},
	); err != nil {
		return "", fmt.Errorf("list engine pods of Instance %s: %w", c.Name(), err)
	}
	size := 0
	if kc.Spec.Cassandra != nil {
		for _, dc := range kc.Spec.Cassandra.Datacenters {
			size += int(dc.Size)
		}
	}
	ready := 0
	for i := range pods.Items {
		if medusaReady(&pods.Items[i]) {
			ready++
		}
	}
	if ready < size || ready < len(pods.Items) {
		return messageBackupWaitsForMedusa, nil
	}
	return "", nil
}

// medusaReady reports whether the pod is running, not being deleted, and has
// a ready Medusa container.
func medusaReady(pod *corev1.Pod) bool {
	if !pod.DeletionTimestamp.IsZero() {
		return false
	}
	for _, status := range pod.Status.ContainerStatuses {
		if status.Name == medusaContainer {
			return status.Ready
		}
	}
	return false
}

// syncScheduledRun reports the status of a mirrored scheduled backup from its
// underlying MedusaBackupJob, which shares the Backup CR's name and was
// already created by k8ssandra-operator's MedusaBackupScheduleReconciler.
// Unlike SyncBackup's on-demand path, this never creates a MedusaBackupJob --
// it only observes one and adopts it.
func syncScheduledRun(c *controller.Context, backup *backupv1alpha1.Backup) (controller.BackupExecutionStatus, error) {
	job := &medusaapi.MedusaBackupJob{}
	if err := c.Get(job, backup.Name); err != nil {
		if apierrors.IsNotFound(err) {
			return controller.BackupExecutionStatus{
				State:   backupv1alpha1.BackupStatePending,
				Message: "waiting for scheduled MedusaBackupJob",
			}, nil
		}
		return controller.BackupExecutionStatus{}, fmt.Errorf("get MedusaBackupJob %s: %w", backup.Name, err)
	}

	// k8ssandra-operator's schedule reconciler creates this job with no
	// owner reference, but medusabackupjob_controller.go races to add its
	// own non-controller CassandraDatacenter owner reference as soon as it
	// first reconciles the job -- checking len(OwnerReferences) == 0 would
	// then see that unrelated reference and wrongly conclude the job is
	// already adopted. Check specifically for a *controller* owner, which
	// only this method or SyncBackup's on-demand path ever sets.
	changed := markPITRBackup(c, job)
	if metav1.GetControllerOf(job) == nil {
		if err := controllerutil.SetControllerReference(backup, job, c.Client().Scheme()); err != nil {
			return controller.BackupExecutionStatus{}, fmt.Errorf("adopt MedusaBackupJob %s: %w", job.Name, err)
		}
		changed = true
	}
	if changed {
		if err := c.Client().Update(c.Context(), job); err != nil {
			return controller.BackupExecutionStatus{}, fmt.Errorf("update MedusaBackupJob %s metadata: %w", job.Name, err)
		}
	}

	return mapBackupJobStatus(job), nil
}

// mapBackupJobStatus translates a MedusaBackupJob's status into an
// OpenEverest backup execution status. Shared by on-demand backups
// (SyncBackup) and mirrored scheduled runs (syncScheduledRun).
func mapBackupJobStatus(job *medusaapi.MedusaBackupJob) controller.BackupExecutionStatus {
	exec := controller.BackupExecutionStatus{
		OperatorBackupRef: &commonv1alpha1.TypedObjectRef{
			Group: medusaapi.GroupVersion.Group,
			Kind:  "MedusaBackupJob",
			Name:  job.Name,
		},
		State: backupv1alpha1.BackupStatePending,
	}

	// The runtime keeps the last non-empty message, so every state sets one
	// to replace the message SyncBackup reported while it waited.
	switch {
	case len(job.Status.Failed) > 0:
		exec.State = backupv1alpha1.BackupStateFailed
		exec.Message = fmt.Sprintf("backup failed on nodes: %v", job.Status.Failed)
	case !job.Status.FinishTime.IsZero():
		finished := job.Status.FinishTime
		exec.State = backupv1alpha1.BackupStateSucceeded
		exec.Message = "Backup completed"
		exec.CompletedAt = &finished
	case !job.Status.StartTime.IsZero():
		exec.State = backupv1alpha1.BackupStateRunning
		exec.Message = "Medusa is backing up the Cassandra nodes"
	default:
		exec.Message = "Waiting for Medusa to start the backup"
	}
	return exec
}

// SyncRestore resolves the source Backup, creates or updates the
// MedusaRestoreJob, and maps its status to an OpenEverest restore execution
// status.
func (p *Provider) SyncRestore(c *controller.Context, restore *backupv1alpha1.Restore) (controller.RestoreExecutionStatus, error) {
	dcName, err := datacenterNameFor(c)
	if err != nil {
		return controller.RestoreExecutionStatus{}, err
	}

	var backupName, targetTimestamp string
	switch restore.Spec.DataSource.Type {
	case backupv1alpha1.DataSourceTypeBackup:
		source := restore.Spec.DataSource.Backup
		if source == nil || source.BackupRef.Name == "" {
			return controller.RestoreExecutionStatus{
				State:   backupv1alpha1.RestoreStateFailed,
				Message: "Restore dataSource.backup.backupRef is required",
			}, nil
		}
		backup := &backupv1alpha1.Backup{}
		if err := c.Get(backup, source.BackupRef.Name); err != nil {
			return controller.RestoreExecutionStatus{
				State:   backupv1alpha1.RestoreStateFailed,
				Message: fmt.Sprintf("source Backup %q not found", source.BackupRef.Name),
			}, nil
		}
		backupName = backup.Name

	case backupv1alpha1.DataSourceTypePointInTime:
		live := &medusaapi.MedusaRestoreJob{}
		err = c.Get(live, restore.Name)
		switch {
		case err == nil && live.Spec.TargetTimestamp != "":
			// A "latest" restore must remain pinned to the timestamp selected
			// on its first reconciliation. K8ssandra's admission webhook
			// deliberately freezes restore specs after they start.
			targetTimestamp = live.Spec.TargetTimestamp
		case err == nil, apierrors.IsNotFound(err):
			var pending *controller.RestoreExecutionStatus
			targetTimestamp, pending, err = resolvePITRTarget(c, restore)
			if err != nil {
				return controller.RestoreExecutionStatus{}, err
			}
			if pending != nil {
				return *pending, nil
			}
		default:
			return controller.RestoreExecutionStatus{}, fmt.Errorf("get MedusaRestoreJob %s: %w", restore.Name, err)
		}

	default:
		return controller.RestoreExecutionStatus{
			State:   backupv1alpha1.RestoreStateFailed,
			Message: fmt.Sprintf("unsupported dataSource type %q", restore.Spec.DataSource.Type),
		}, nil
	}

	job := &medusaapi.MedusaRestoreJob{
		ObjectMeta: metav1.ObjectMeta{Name: restore.Name, Namespace: restore.Namespace},
	}
	if _, err := controllerutil.CreateOrUpdate(c.Context(), c.Client(), job, func() error {
		job.Spec.Backup = backupName
		job.Spec.TargetTimestamp = targetTimestamp
		job.Spec.CassandraDatacenter = dcName
		return controllerutil.SetControllerReference(restore, job, c.Client().Scheme())
	}); err != nil {
		return controller.RestoreExecutionStatus{}, err
	}

	exec := controller.RestoreExecutionStatus{
		OperatorRestoreRef: &commonv1alpha1.TypedObjectRef{
			Group: medusaapi.GroupVersion.Group,
			Kind:  "MedusaRestoreJob",
			Name:  job.Name,
		},
		State: backupv1alpha1.RestoreStatePending,
	}

	switch {
	case len(job.Status.Failed) > 0:
		exec.State = backupv1alpha1.RestoreStateFailed
		exec.Message = job.Status.Message
	case !job.Status.FinishTime.IsZero() && job.Status.Message != "":
		finished := job.Status.FinishTime
		exec.State = backupv1alpha1.RestoreStateFailed
		exec.Message = job.Status.Message
		exec.CompletedAt = &finished
	case !job.Status.FinishTime.IsZero():
		finished := job.Status.FinishTime
		exec.State = backupv1alpha1.RestoreStateSucceeded
		exec.CompletedAt = &finished
	case !job.Status.StartTime.IsZero():
		exec.State = backupv1alpha1.RestoreStateRunning
		exec.Message = job.Status.Message
	}
	return exec, nil
}

// CleanupBackup deletes the MedusaBackupJob. Returns true only when fully gone.
func (p *Provider) CleanupBackup(c *controller.Context, backup *backupv1alpha1.Backup) (bool, error) {
	job := &medusaapi.MedusaBackupJob{}
	err := c.Get(job, backup.Name)
	if apierrors.IsNotFound(err) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	if job.DeletionTimestamp.IsZero() {
		return false, c.Delete(job)
	}
	return false, nil
}

// CleanupRestore deletes the MedusaRestoreJob. Returns true only when fully gone.
func (p *Provider) CleanupRestore(c *controller.Context, restore *backupv1alpha1.Restore) (bool, error) {
	job := &medusaapi.MedusaRestoreJob{}
	err := c.Get(job, restore.Name)
	if apierrors.IsNotFound(err) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	if job.DeletionTimestamp.IsZero() {
		return false, c.Delete(job)
	}
	return false, nil
}

// BackupWatches registers a watch on Medusa backup jobs.
func (p *Provider) BackupWatches() []controller.WatchConfig {
	return []controller.WatchConfig{
		controller.WatchOwned(&medusaapi.MedusaBackupJob{}),
	}
}

// RestoreWatches registers a watch on Medusa restore jobs.
func (p *Provider) RestoreWatches() []controller.WatchConfig {
	return []controller.WatchConfig{
		controller.WatchOwned(&medusaapi.MedusaRestoreJob{}),
	}
}
