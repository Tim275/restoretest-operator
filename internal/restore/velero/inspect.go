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
	"fmt"
	"maps"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	restoretestv1alpha1 "github.com/Tim275/restoretest-operator/api/v1alpha1"
	"github.com/Tim275/restoretest-operator/internal/restore"
)

// Inspect compares what was restored with what the backup holds.
func (e Engine) Inspect(
	ctx context.Context, test *restoretestv1alpha1.RestoreTest, scratch client.Object,
) (restore.Result, error) {
	var result restore.Result
	done, err := toRestore(scratch)
	if err != nil {
		return result, err
	}
	if done.Status.Phase != completed {
		result.Problems = append(result.Problems, failure(done))
	}

	backups, err := e.backups(ctx, test.Namespace, test.Spec.VeleroSchedule)
	if err != nil {
		return result, err
	}
	i := slices.IndexFunc(backups, func(b backup) bool { return b.Name == done.Spec.BackupName })
	if i < 0 {
		result.Problems = append(result.Problems, "backup "+done.Spec.BackupName+" is gone")
		return result, nil
	}
	from := backups[i]
	result.BackupTime = from.Status.StartTimestamp.Time
	saved, err := e.savedVolumes(ctx, from, slices.Collect(maps.Keys(done.Spec.NamespaceMapping)))
	if err != nil {
		return result, err
	}
	if len(saved) == 0 {
		inspectObjects(done, &result)
		return result, nil
	}
	if err := e.inspectVolumes(ctx, done, saved, &result); err != nil {
		return result, err
	}
	forgotten, err := e.forgottenClaims(ctx, done, from, saved)
	for _, name := range forgotten {
		result.Problems = append(result.Problems, name+" is not in the backup")
	}
	if err != nil || len(result.Problems) > 0 || len(test.Spec.VolumeChecks) == 0 {
		return result, err
	}
	result.Problems, err = e.runChecks(ctx, test)
	result.Summary += fmt.Sprintf(", %d checks", len(test.Spec.VolumeChecks))
	return result, err
}

func failure(of veleroRestore) string {
	reasons := strings.Join(append(of.Status.ValidationErrors, of.Status.FailureReason), " ")
	return strings.TrimSpace(fmt.Sprintf("restore of %s is %s with %d errors %s",
		of.Spec.BackupName, of.Status.Phase, of.Status.Errors, reasons))
}

func inspectObjects(done veleroRestore, result *restore.Result) {
	items := done.Status.Progress.ItemsRestored
	result.Summary = fmt.Sprintf("%d secrets and config maps from %s", items, done.Spec.BackupName)
	// Kubernetes puts the config map kube-root-ca.crt into every namespace
	if items <= len(done.Spec.NamespaceMapping) {
		result.Problems = append(result.Problems, "there is nothing in the backup")
	}
}

// inspectVolumes compares the byte count of every restored volume with the saved one.
func (e Engine) inspectVolumes(ctx context.Context, done veleroRestore, saved []upload, result *restore.Result) error {
	downloads, err := e.downloads(ctx, client.ObjectKey{Namespace: done.Namespace, Name: done.Name})
	if err != nil {
		return err
	}
	restored := map[string]download{}
	for _, download := range downloads {
		restored[download.volume()] = download
	}

	var allBytes int64
	savedNames := map[string]bool{}
	for _, upload := range saved {
		name := upload.volume()
		savedNames[name] = true
		download, found := restored[name]
		if !found {
			result.Problems = append(result.Problems, name+" is missing")
			continue
		}
		got, want := download.Status.Progress.BytesDone, upload.Status.Progress.BytesDone
		if download.Status.Phase != completed {
			problem := name + " is " + download.Status.Phase + " " + download.Status.Message
			result.Problems = append(result.Problems, strings.TrimSpace(problem))
		} else if got != want {
			result.Problems = append(result.Problems, fmt.Sprintf("%s has %d of %d bytes", name, got, want))
		}
		allBytes += got
		result.Volumes = append(result.Volumes, restoretestv1alpha1.VolumeStatus{
			Namespace: upload.Spec.SourceNamespace, Name: upload.Spec.SourcePVC, Bytes: got,
		})
	}

	claims, err := e.restoredClaims(ctx, done)
	if err != nil {
		return err
	}
	for _, name := range claims {
		if !savedNames[name] {
			result.Problems = append(result.Problems, name+" is in the backup without its data")
		}
	}
	if allBytes == 0 && len(result.Problems) == 0 {
		result.Problems = append(result.Problems, "there is no data in any volume")
	}
	result.Summary = fmt.Sprintf("%d volumes, %d bytes from %s", len(result.Volumes), allBytes, done.Spec.BackupName)
	return nil
}

// restoredClaims returns the volume claims in the scratch namespaces, named like in the source.
func (e Engine) restoredClaims(ctx context.Context, done veleroRestore) ([]string, error) {
	var names []string
	for source, target := range done.Spec.NamespaceMapping {
		var claims corev1.PersistentVolumeClaimList
		if err := e.Client.List(ctx, &claims, client.InNamespace(target)); err != nil {
			return nil, err
		}
		for _, claim := range claims.Items {
			names = append(names, source+"/"+claim.Name)
		}
	}
	slices.Sort(names)
	return names, nil
}

// forgottenClaims returns the volume claims of the source that are older than the backup, but not in it.
// The label of Velero takes one out, the label selector of the schedule does not.
func (e Engine) forgottenClaims(
	ctx context.Context, done veleroRestore, from backup, saved []upload,
) ([]string, error) {
	known := map[string]bool{}
	for _, upload := range saved {
		known[upload.volume()] = true
	}
	restored, err := e.restoredClaims(ctx, done)
	if err != nil {
		return nil, err
	}
	for _, name := range restored {
		known[name] = true
	}

	var names []string
	for namespace := range done.Spec.NamespaceMapping {
		var claims corev1.PersistentVolumeClaimList
		if err := e.Client.List(ctx, &claims, client.InNamespace(namespace)); err != nil {
			return nil, err
		}
		for _, claim := range claims.Items {
			name := namespace + "/" + claim.Name
			old := claim.CreationTimestamp.Before(&from.Status.StartTimestamp)
			wanted := claim.Status.Phase == corev1.ClaimBound && claim.Labels[excludeLabel] != "true"
			if old && wanted && !known[name] {
				names = append(names, name)
			}
		}
	}
	slices.Sort(names)
	return names, nil
}
