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

// Package velero restores the last backup of a Velero schedule into namespaces of its own.
// It never restores anything that runs: only the volumes, or the secrets and config maps if there are no volumes.
package velero

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	restoretestv1alpha1 "github.com/Tim275/restoretest-operator/api/v1alpha1"
	"github.com/Tim275/restoretest-operator/internal/restore"
)

// Engine implements restore.Engine.
type Engine struct {
	Client client.Client
}

func (e Engine) Empty() client.Object { return newObject(apiV1, "Restore") }

// Build describes a Restore of the last backup that maps every namespace to a scratch namespace.
func (e Engine) Build(ctx context.Context, test *restoretestv1alpha1.RestoreTest) (client.Object, error) {
	key := client.ObjectKey{Namespace: test.Namespace, Name: test.Spec.VeleroSchedule}
	err := e.Client.Get(ctx, key, newObject(apiV1, "Schedule"))
	if apierrors.IsNotFound(err) {
		return nil, restore.NotRestorable("schedule " + key.Name + " not found")
	}
	if err != nil {
		return nil, err
	}
	last, err := e.lastBackup(ctx, test)
	if err != nil {
		return nil, err
	}
	namespaces, err := e.namespaces(ctx, test, last)
	if err != nil {
		return nil, err
	}
	volumes, err := e.savedVolumes(ctx, last, namespaces)
	if err != nil {
		return nil, err
	}

	for _, check := range test.Spec.VolumeChecks {
		name := check.Namespace + "/" + check.Claim
		if !slices.ContainsFunc(volumes, func(u upload) bool { return u.volume() == name }) {
			return nil, restore.NotRestorable("there is a check for " + name + ", but no such volume in backup " + last.Name)
		}
	}

	included, mapping := []any{}, map[string]any{}
	for _, namespace := range namespaces {
		included = append(included, namespace)
		mapping[namespace] = scratchNamespace(test, namespace)
	}
	spec := map[string]any{
		"backupName":           last.Name,
		"includedNamespaces":   included,
		"namespaceMapping":     mapping,
		"itemOperationTimeout": restore.Timeout(test).String(),
	}
	if len(volumes) > 0 {
		// never persistentvolumes: one without saved data would come back pointing to the storage of the source
		spec["includedResources"] = []any{"persistentvolumeclaims"}
		spec["restorePVs"] = true
	} else {
		spec["includedResources"] = []any{"secrets", "configmaps"}
		spec["restorePVs"] = false
		// a copy of these would make the bucket provisioner touch the real bucket
		spec["labelSelector"] = map[string]any{"matchExpressions": []any{
			map[string]any{"key": "bucket-provisioner", "operator": "DoesNotExist"},
		}}
	}
	scratch := newObject(apiV1, "Restore")
	scratch.Object["spec"] = spec
	scratch.SetLabels(map[string]string{restore.UIDLabel: string(test.UID)})
	return scratch, nil
}

func scratchNamespace(test *restoretestv1alpha1.RestoreTest, namespace string) string {
	return restore.ScratchKey(test).Name + "-" + namespace
}

// lastBackup returns the newest complete backup of the schedule.
func (e Engine) lastBackup(ctx context.Context, test *restoretestv1alpha1.RestoreTest) (backup, error) {
	backups, err := e.backups(ctx, test.Namespace, test.Spec.VeleroSchedule)
	if err != nil {
		return backup{}, err
	}
	var last backup
	for _, candidate := range backups {
		if candidate.Status.Phase == completed && candidate.Status.StartTimestamp.After(last.Status.StartTimestamp.Time) {
			last = candidate
		}
	}
	if last.Name == "" {
		return backup{}, restore.NotRestorable("schedule " + test.Spec.VeleroSchedule + " has no complete backup")
	}
	return last, nil
}

// namespaces returns the ones to restore: those of the test, or all that the backup names.
func (e Engine) namespaces(
	ctx context.Context, test *restoretestv1alpha1.RestoreTest, from backup,
) ([]string, error) {
	namespaces := test.Spec.Namespaces
	if len(namespaces) == 0 {
		if from.holdsAllNamespaces() {
			return nil, restore.NotRestorable(
				"backup " + from.Name + " holds all namespaces, set namespaces to the ones to test")
		}
		namespaces = from.Spec.IncludedNamespaces
	}

	for _, namespace := range namespaces {
		if target := scratchNamespace(test, namespace); len(target) > validation.DNS1123LabelMaxLength {
			return nil, restore.NotRestorable(
				"namespace " + target + " would be too long, choose a shorter name for the test")
		}
		if !from.holdsAllNamespaces() {
			if !slices.Contains(from.Spec.IncludedNamespaces, namespace) {
				return nil, restore.NotRestorable("namespace " + namespace + " is not in backup " + from.Name)
			}
			continue
		}
		err := e.Client.Get(ctx, client.ObjectKey{Name: namespace}, &corev1.Namespace{})
		if apierrors.IsNotFound(err) {
			return nil, restore.NotRestorable("namespace " + namespace + " not found")
		}
		if err != nil {
			return nil, err
		}
	}
	return namespaces, nil
}

// savedVolumes returns the volumes that the backup holds of the namespaces.
// If Velero wanted to save volumes, every namespace must have at least one.
func (e Engine) savedVolumes(ctx context.Context, from backup, namespaces []string) ([]upload, error) {
	files, err := e.fileBackups(ctx, from)
	if err != nil {
		return nil, err
	}
	if files > 0 {
		return nil, restore.NotRestorable(
			"backup " + from.Name + " has file system backups of volumes, they cannot be tested without their pods")
	}
	uploads, err := e.uploads(ctx, from)
	if err != nil {
		return nil, err
	}
	if len(uploads) == 0 && !from.triedVolumes() {
		return nil, nil
	}

	var volumes []upload
	for _, namespace := range slices.Sorted(slices.Values(namespaces)) {
		found := false
		for _, upload := range uploads {
			if upload.Spec.SourceNamespace == namespace {
				volumes = append(volumes, upload)
				found = true
			}
		}
		if !found {
			return nil, restore.NotRestorable(
				"backup " + from.Name + " holds no volume of namespace " + namespace + " from the data mover")
		}
	}
	return volumes, nil
}

// Prepare creates the scratch namespaces. They cannot have an owner reference, so the test gets a finalizer first.
func (e Engine) Prepare(ctx context.Context, test *restoretestv1alpha1.RestoreTest, scratch client.Object) error {
	planned, err := toRestore(scratch)
	if err != nil {
		return err
	}
	var missing []string
	for _, name := range slices.Sorted(maps.Values(planned.Spec.NamespaceMapping)) {
		var namespace corev1.Namespace
		err := e.Client.Get(ctx, client.ObjectKey{Name: name}, &namespace)
		switch {
		case apierrors.IsNotFound(err):
			missing = append(missing, name)
		case err != nil:
			return err
		case !restore.Owns(test, &namespace):
			return restore.NotRestorable("namespace " + name + " exists and does not belong to this test")
		case !namespace.DeletionTimestamp.IsZero():
			return fmt.Errorf("namespace %s is still being deleted", name)
		}
	}

	if err := restore.PatchFinalizer(ctx, e.Client, test, controllerutil.AddFinalizer); err != nil {
		return err
	}
	for _, name := range missing {
		namespace := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
			Name: name,
			Labels: map[string]string{
				restore.UIDLabel: string(test.UID),
				// no pod in here can take over its node
				"pod-security.kubernetes.io/enforce": "baseline",
			},
		}}
		if err := e.Client.Create(ctx, namespace); err != nil {
			return err
		}
	}
	return nil
}

func (e Engine) Ready(scratch client.Object) (time.Time, string) {
	running, err := toRestore(scratch)
	switch {
	case err != nil:
		return time.Time{}, err.Error()
	case !running.ended():
		return time.Time{}, "restore is " + running.Status.Phase
	case running.Status.CompletionTimestamp == nil: // Velero refused it
		return running.CreationTimestamp.Time, ""
	}
	return running.Status.CompletionTimestamp.Time, ""
}
