/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// ConditionVerified is True once a restored backup passed the check.
const ConditionVerified = "Verified"

// Reasons of the condition Verified.
const (
	ReasonRestoring       = "Restoring"
	ReasonPassed          = "Passed"
	ReasonCheckFailed     = "CheckFailed"
	ReasonTimeout         = "Timeout"
	ReasonNotRestorable   = "NotRestorable"
	ReasonInvalidSchedule = "InvalidSchedule"
	ReasonNameTaken       = "NameTaken"
)

// RestoreTestSpec says which backup to test and how. A change starts a new test.
// +kubebuilder:validation:XValidation:rule="[has(self.cluster), has(self.physicalBackup), has(self.veleroSchedule)].exists_one(x, x)",message="set one of cluster, physicalBackup and veleroSchedule"
// +kubebuilder:validation:XValidation:rule="has(self.cluster) == has(oldSelf.cluster) && has(self.physicalBackup) == has(oldSelf.physicalBackup)",message="create a new RestoreTest for another kind of backup"
// +kubebuilder:validation:XValidation:rule="!has(self.veleroSchedule) || !(has(self.query) || has(self.storageClass))",message="veleroSchedule goes with neither query nor storageClass"
// +kubebuilder:validation:XValidation:rule="has(self.veleroSchedule) || !has(self.namespaces)",message="namespaces needs veleroSchedule"
// +kubebuilder:validation:XValidation:rule="has(self.veleroSchedule) || !has(self.volumeChecks)",message="volumeChecks needs veleroSchedule"
// +kubebuilder:validation:XValidation:rule="has(self.database) == has(self.query)",message="set database and query together"
type RestoreTestSpec struct {
	// cluster is the CloudNativePG cluster, in the same namespace, whose backup is restored.
	// +kubebuilder:validation:MinLength=1
	// +optional
	Cluster string `json:"cluster,omitempty"`

	// physicalBackup is the PhysicalBackup of the mariadb-operator, in the same namespace, that is restored.
	// +kubebuilder:validation:MinLength=1
	// +optional
	PhysicalBackup string `json:"physicalBackup,omitempty"`

	// veleroSchedule is the Schedule of Velero, in the same namespace, whose last backup is restored.
	// +kubebuilder:validation:MinLength=1
	// +optional
	VeleroSchedule string `json:"veleroSchedule,omitempty"`

	// namespaces to restore from the backup of veleroSchedule, by default all that it includes.
	// A schedule for the whole cluster needs them.
	// +listType=set
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=64
	// +kubebuilder:validation:items:MinLength=1
	// +kubebuilder:validation:items:MaxLength=63
	// +optional
	Namespaces []string `json:"namespaces,omitempty"`

	// volumeChecks look into restored volumes, each in a pod of its own.
	// +listType=map
	// +listMapKey=namespace
	// +listMapKey=claim
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=64
	// +optional
	VolumeChecks []VolumeCheck `json:"volumeChecks,omitempty"`

	// database is where the query runs.
	// +kubebuilder:validation:MinLength=1
	// +optional
	Database string `json:"database,omitempty"`

	// query is an additional check. It returns one number, which must be at least 1.
	// +kubebuilder:validation:MinLength=1
	// +optional
	Query string `json:"query,omitempty"`

	// storageClass of the scratch database, by default the one of the source. It must have
	// reclaimPolicy Delete, otherwise every test leaves a volume behind.
	// +optional
	StorageClass string `json:"storageClass,omitempty"`

	// maxBackupAge fails the test if the backup is older, for example 26h. Without it the age is only reported.
	// For PostgreSQL the last base backup counts, not the WAL after it.
	// +kubebuilder:validation:XValidation:rule="duration(self) >= duration('1m')",message="must be at least 1m"
	// +optional
	MaxBackupAge *metav1.Duration `json:"maxBackupAge,omitempty"`

	// timeout for the restore and the check together, by default 30m.
	// +kubebuilder:validation:XValidation:rule="duration(self) >= duration('1m')",message="must be at least 1m"
	// +optional
	Timeout *metav1.Duration `json:"timeout,omitempty"`

	// schedule repeats the test, as five cron fields in UTC. Without it the test runs once.
	// +optional
	Schedule string `json:"schedule,omitempty"`
}

// VolumeCheck runs a command on the restored copy of a volume. The check passes if the command exits with 0.
// The pod has the copy at /data, no network and no rights in the cluster.
type VolumeCheck struct {
	// namespace of the volume claim in the source.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	Namespace string `json:"namespace"`

	// claim is the name of the volume claim.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Claim string `json:"claim"`

	// image with the command.
	// +kubebuilder:validation:MinLength=1
	Image string `json:"image"`

	// command to run. The end of its output is in the result if it fails.
	// +listType=atomic
	// +kubebuilder:validation:MinItems=1
	Command []string `json:"command"`

	// runAsUser is the id of the user who may read the files.
	// +kubebuilder:validation:Minimum=0
	RunAsUser int64 `json:"runAsUser"`
}

// RestoreTestStatus is the result of the last test.
type RestoreTestStatus struct {
	// lastRunTime is when the last test ended.
	// +optional
	LastRunTime *metav1.Time `json:"lastRunTime,omitempty"`

	// +optional
	LastSuccessTime *metav1.Time `json:"lastSuccessTime,omitempty"`

	// restoreDuration is the time until the scratch copy was ready.
	// +optional
	RestoreDuration *metav1.Duration `json:"restoreDuration,omitempty"`

	// backupTime is when the backup was started.
	// +optional
	BackupTime *metav1.Time `json:"backupTime,omitempty"`

	// databases are the ones found in the backup.
	// +listType=map
	// +listMapKey=name
	// +optional
	Databases []DatabaseStatus `json:"databases,omitempty"`

	// volumes are the ones restored by Velero.
	// +listType=map
	// +listMapKey=namespace
	// +listMapKey=name
	// +optional
	Volumes []VolumeStatus `json:"volumes,omitempty"`

	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// DatabaseStatus is what the backup holds of one database.
type DatabaseStatus struct {
	Name   string `json:"name"`
	Tables int64  `json:"tables"`
	Rows   int64  `json:"rows"`
}

// VolumeStatus is what the backup holds of one volume claim.
type VolumeStatus struct {
	Namespace string `json:"namespace"`
	Name      string `json:"name"`
	Bytes     int64  `json:"bytes"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Result",type=string,JSONPath=`.status.conditions[?(@.type=="Verified")].reason`
// +kubebuilder:printcolumn:name="Duration",type=string,JSONPath=`.status.restoreDuration`
// +kubebuilder:printcolumn:name="Backup Age",type=date,JSONPath=`.status.backupTime`
// +kubebuilder:printcolumn:name="Last Run",type=date,JSONPath=`.status.lastRunTime`
// +kubebuilder:printcolumn:name="Last Success",type=date,JSONPath=`.status.lastSuccessTime`
// +kubebuilder:printcolumn:name="Message",type=string,priority=1,JSONPath=`.status.conditions[?(@.type=="Verified")].message`

// RestoreTest is the Schema for the restoretests API
type RestoreTest struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is a standard object metadata
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// spec defines the desired state of RestoreTest
	// +required
	Spec RestoreTestSpec `json:"spec"`

	// status defines the observed state of RestoreTest
	// +optional
	Status RestoreTestStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// RestoreTestList contains a list of RestoreTest
type RestoreTestList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []RestoreTest `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &RestoreTest{}, &RestoreTestList{})
		return nil
	})
}
