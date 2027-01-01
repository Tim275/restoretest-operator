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

package velero

import (
	"context"
	"encoding/json"
	"slices"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// These are the parts of the Velero objects that the engine reads. All of Velero as a dependency would be too much.

const (
	apiV1       = "velero.io/v1"
	apiV2alpha1 = "velero.io/v2alpha1" // of the data mover

	completed = "Completed"

	scheduleLabel  = "velero.io/schedule-name"
	excludeLabel   = "velero.io/exclude-from-backup"
	backupUIDLabel = "velero.io/backup-uid"
	restoreLabel   = "velero.io/restore-name"
)

type backup struct {
	metav1.ObjectMeta `json:"metadata"`
	Spec              struct {
		IncludedNamespaces []string `json:"includedNamespaces"`
		SnapshotMoveData   bool     `json:"snapshotMoveData"`
	} `json:"spec"`
	Status struct {
		Phase string `json:"phase"`
		// StartTimestamp stays the same when Velero reads the backup from the bucket again, unlike the creationTimestamp.
		StartTimestamp                metav1.Time `json:"startTimestamp"`
		BackupItemOperationsAttempted int         `json:"backupItemOperationsAttempted"`
		CSIVolumeSnapshotsAttempted   int         `json:"csiVolumeSnapshotsAttempted"`
		VolumeSnapshotsAttempted      int         `json:"volumeSnapshotsAttempted"`
	} `json:"status"`
}

// holdsAllNamespaces is also true for patterns like "team-*".
func (b backup) holdsAllNamespaces() bool {
	names := b.Spec.IncludedNamespaces
	return len(names) == 0 || strings.Contains(strings.Join(names, ""), "*")
}

// triedVolumes reports whether Velero wanted to save volumes, well or not.
func (b backup) triedVolumes() bool {
	return b.Spec.SnapshotMoveData || b.Status.BackupItemOperationsAttempted > 0 ||
		b.Status.CSIVolumeSnapshotsAttempted > 0 || b.Status.VolumeSnapshotsAttempted > 0
}

type veleroRestore struct {
	metav1.ObjectMeta `json:"metadata"`
	Spec              struct {
		BackupName string `json:"backupName"`
		// NamespaceMapping maps the namespaces of the source to the scratch namespaces.
		NamespaceMapping map[string]string `json:"namespaceMapping"`
	} `json:"spec"`
	Status struct {
		Phase               string       `json:"phase"`
		CompletionTimestamp *metav1.Time `json:"completionTimestamp"`
		FailureReason       string       `json:"failureReason"`
		ValidationErrors    []string     `json:"validationErrors"`
		Errors              int          `json:"errors"`
		Progress            struct {
			ItemsRestored int `json:"itemsRestored"`
		} `json:"progress"`
	} `json:"status"`
}

// ended reports whether Velero is done with the restore, well or not.
func (r veleroRestore) ended() bool {
	return slices.Contains([]string{completed, "PartiallyFailed", "Failed", "FailedValidation"}, r.Status.Phase)
}

// upload is a DataUpload, one saved volume.
type upload struct {
	Spec struct {
		SourceNamespace string `json:"sourceNamespace"`
		SourcePVC       string `json:"sourcePVC"`
	} `json:"spec"`
	Status transfer `json:"status"`
}

func (u upload) volume() string { return u.Spec.SourceNamespace + "/" + u.Spec.SourcePVC }

// download is a DataDownload, one restored volume.
type download struct {
	metav1.ObjectMeta `json:"metadata"`
	Spec              struct {
		SourceNamespace string `json:"sourceNamespace"`
		TargetVolume    struct {
			PVC string `json:"pvc"`
		} `json:"targetVolume"`
	} `json:"spec"`
	Status transfer `json:"status"`
}

func (d download) volume() string { return d.Spec.SourceNamespace + "/" + d.Spec.TargetVolume.PVC }

type transfer struct {
	Phase    string `json:"phase"`
	Message  string `json:"message"`
	Progress struct {
		BytesDone int64 `json:"bytesDone"`
	} `json:"progress"`
}

func newObject(apiVersion, kind string) *unstructured.Unstructured {
	object := &unstructured.Unstructured{}
	object.SetAPIVersion(apiVersion)
	object.SetKind(kind)
	return object
}

func toRestore(object client.Object) (restore veleroRestore, err error) {
	content := object.(*unstructured.Unstructured).Object
	err = runtime.DefaultUnstructuredConverter.FromUnstructured(content, &restore)
	return restore, err
}

func (e Engine) backups(ctx context.Context, namespace, schedule string) ([]backup, error) {
	var list struct{ Items []backup }
	err := e.list(ctx, apiV1, "BackupList", namespace, client.MatchingLabels{scheduleLabel: schedule}, &list)
	return list.Items, err
}

func (e Engine) uploads(ctx context.Context, from backup) ([]upload, error) {
	var list struct{ Items []upload }
	labels := client.MatchingLabels{backupUIDLabel: string(from.UID)}
	err := e.list(ctx, apiV2alpha1, "DataUploadList", from.Namespace, labels, &list)
	return list.Items, err
}

func (e Engine) downloads(ctx context.Context, key client.ObjectKey) ([]download, error) {
	var list struct{ Items []download }
	err := e.list(ctx, apiV2alpha1, "DataDownloadList", key.Namespace, client.MatchingLabels{restoreLabel: key.Name}, &list)
	return list.Items, err
}

// fileBackups returns how many volumes were copied file by file, the other way of Velero to save them.
func (e Engine) fileBackups(ctx context.Context, from backup) (int, error) {
	var list struct{ Items []struct{} }
	labels := client.MatchingLabels{backupUIDLabel: string(from.UID)}
	err := e.list(ctx, apiV1, "PodVolumeBackupList", from.Namespace, labels, &list)
	return len(list.Items), err
}

// list reads the objects with the labels and decodes them into a struct with the field Items.
func (e Engine) list(
	ctx context.Context, apiVersion, kind, namespace string, labels client.MatchingLabels, into any,
) error {
	var objects unstructured.UnstructuredList
	objects.SetAPIVersion(apiVersion)
	objects.SetKind(kind)
	if err := e.Client.List(ctx, &objects, client.InNamespace(namespace), labels); err != nil {
		return err
	}
	data, err := objects.MarshalJSON()
	if err != nil {
		return err
	}
	return json.Unmarshal(data, into)
}
