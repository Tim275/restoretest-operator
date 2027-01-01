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
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	restoretestv1alpha1 "github.com/Tim275/restoretest-operator/api/v1alpha1"
	"github.com/Tim275/restoretest-operator/internal/restore"
)

// Remove leaves no volume behind, so the order matters: stop Velero, mark the volumes for deletion,
// delete the namespaces, wait until both are gone, delete the Restore.
func (e Engine) Remove(ctx context.Context, test *restoretestv1alpha1.RestoreTest) (bool, error) {
	scratch, err := e.ownRestore(ctx, test)
	if err != nil {
		return false, err
	}
	var started veleroRestore
	var downloads []download
	if scratch != nil {
		if started, err = toRestore(scratch); err != nil {
			return false, err
		}
		if downloads, err = e.downloads(ctx, restore.ScratchKey(test)); err != nil {
			return false, err
		}
		if !started.ended() {
			return false, e.cancel(ctx, downloads)
		}
	}

	namespaces, err := e.scratchNamespaces(ctx, test)
	if err != nil {
		return false, err
	}
	volumes, err := e.scratchVolumes(ctx, test, started, downloads, namespaces)
	if err != nil {
		return false, err
	}
	for _, volume := range volumes {
		if volume.Spec.PersistentVolumeReclaimPolicy == corev1.PersistentVolumeReclaimDelete {
			continue
		}
		if err := e.patch(ctx, &volume, `{"spec":{"persistentVolumeReclaimPolicy":"Delete"}}`); err != nil {
			return false, err
		}
	}
	for _, namespace := range namespaces {
		if !namespace.DeletionTimestamp.IsZero() {
			continue
		}
		err := e.Client.Delete(ctx, &namespace, client.Preconditions{UID: &namespace.UID})
		if client.IgnoreNotFound(err) != nil {
			return false, err
		}
	}
	if len(namespaces) > 0 || len(volumes) > 0 {
		return false, nil
	}
	if scratch != nil {
		return false, client.IgnoreNotFound(e.Client.Delete(ctx, scratch))
	}
	return true, nil
}

// ownRestore returns the Restore of this test, or nil if there is none. Velero itself may be gone for good.
func (e Engine) ownRestore(ctx context.Context, test *restoretestv1alpha1.RestoreTest) (client.Object, error) {
	scratch := e.Empty()
	err := e.Client.Get(ctx, restore.ScratchKey(test), scratch)
	if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if !restore.Owns(test, scratch) {
		return nil, nil
	}
	return scratch, nil
}

// cancel stops the data mover, which makes Velero end the restore.
func (e Engine) cancel(ctx context.Context, downloads []download) error {
	for _, download := range downloads {
		object := newObject(apiV2alpha1, "DataDownload")
		object.SetNamespace(download.Namespace)
		object.SetName(download.Name)
		if err := e.patch(ctx, object, `{"spec":{"cancel":true}}`); err != nil {
			return err
		}
	}
	return nil
}

func (e Engine) scratchNamespaces(
	ctx context.Context, test *restoretestv1alpha1.RestoreTest,
) ([]corev1.Namespace, error) {
	var labelled corev1.NamespaceList
	err := e.Client.List(ctx, &labelled, client.MatchingLabels{restore.UIDLabel: string(test.UID)})
	if err != nil {
		return nil, err
	}
	var namespaces []corev1.Namespace
	for _, namespace := range labelled.Items {
		if strings.HasPrefix(namespace.Name, scratchNamespace(test, "")) {
			namespaces = append(namespaces, namespace)
		}
	}
	return namespaces, nil
}

// scratchVolumes returns the volumes that this test has created. Two kinds exist:
// those in a scratch namespace, and half restored ones that the data mover still holds in the namespace of Velero.
func (e Engine) scratchVolumes(
	ctx context.Context, test *restoretestv1alpha1.RestoreTest,
	started veleroRestore, downloads []download, namespaces []corev1.Namespace,
) ([]corev1.PersistentVolume, error) {
	// a volume older than its scratch namespace was not created by us and stays
	notBefore := map[string]metav1.Time{}
	for _, name := range started.Spec.NamespaceMapping {
		notBefore[name] = started.CreationTimestamp
	}
	for _, namespace := range namespaces {
		notBefore[namespace.Name] = namespace.CreationTimestamp
	}
	halfRestored := map[string]bool{}
	for _, download := range downloads {
		halfRestored[download.Name] = true
	}

	var all corev1.PersistentVolumeList
	if err := e.Client.List(ctx, &all); err != nil {
		return nil, err
	}
	var ours []corev1.PersistentVolume
	for _, volume := range all.Items {
		claim := volume.Spec.ClaimRef
		if claim == nil {
			continue
		}
		since, inScratch := notBefore[claim.Namespace]
		switch {
		case inScratch && !volume.CreationTimestamp.Before(&since):
			ours = append(ours, volume)
		case claim.Namespace == test.Namespace && halfRestored[claim.Name]:
			ours = append(ours, volume)
		}
	}
	return ours, nil
}

func (e Engine) patch(ctx context.Context, object client.Object, patch string) error {
	return client.IgnoreNotFound(e.Client.Patch(ctx, object, client.RawPatch(types.MergePatchType, []byte(patch))))
}
