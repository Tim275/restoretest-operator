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

// Package restore defines what every kind of backup must be able to do.
package restore

import (
	"context"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	restoretestv1alpha1 "github.com/Tim275/restoretest-operator/api/v1alpha1"
)

const (
	defaultTimeout = 30 * time.Minute

	// UIDLabel marks what belongs to a test but cannot have an owner reference.
	UIDLabel = "restoretest.timourhomelab.org/uid"
	// Finalizer keeps the test until everything with the UIDLabel is gone.
	Finalizer = "restoretest.timourhomelab.org/cleanup"
)

// Engine restores one kind of backup into a scratch copy. The controller calls the methods in this order.
type Engine interface {
	// Empty returns an object of the kind of the scratch copy.
	Empty() client.Object
	// Build describes the scratch copy. It returns NotRestorable if the restore can never work.
	Build(ctx context.Context, test *restoretestv1alpha1.RestoreTest) (client.Object, error)
	// Prepare makes a safe place for the scratch copy before it is created.
	Prepare(ctx context.Context, test *restoretestv1alpha1.RestoreTest, scratch client.Object) error
	// Ready returns when the scratch copy was ready, or a zero time and what it is waiting for.
	Ready(scratch client.Object) (readyAt time.Time, waitingFor string)
	// Inspect checks the restored data. It returns an error only if a later try may work.
	Inspect(ctx context.Context, test *restoretestv1alpha1.RestoreTest, scratch client.Object) (Result, error)
	// Remove deletes the scratch copy step by step and returns true once nothing is left.
	Remove(ctx context.Context, test *restoretestv1alpha1.RestoreTest) (bool, error)
}

// Engines holds one engine for each kind of backup.
type Engines struct {
	Postgres Engine
	MariaDB  Engine
	Velero   Engine
}

// For returns the engine that a test needs.
func (e Engines) For(test *restoretestv1alpha1.RestoreTest) Engine {
	switch {
	case test.Spec.PhysicalBackup != "":
		return e.MariaDB
	case test.Spec.VeleroSchedule != "":
		return e.Velero
	default:
		return e.Postgres
	}
}

// Result is what the check found. The test passed if there are no problems.
type Result struct {
	Summary    string
	Problems   []string
	BackupTime time.Time // zero if unknown
	Databases  []restoretestv1alpha1.DatabaseStatus
	Volumes    []restoretestv1alpha1.VolumeStatus
}

// NotRestorable says why a restore can never work.
type NotRestorable string

func (e NotRestorable) Error() string { return string(e) }

// Timeout returns how long the restore and the check may take together.
func Timeout(test *restoretestv1alpha1.RestoreTest) time.Duration {
	if test.Spec.Timeout == nil {
		return defaultTimeout
	}
	return test.Spec.Timeout.Duration
}

// PatchFinalizer adds or removes the finalizer and sends nothing else. An update would send the whole spec
// and turn 26h into 26h0m0s, which starts the test again.
func PatchFinalizer(
	ctx context.Context, c client.Client, test *restoretestv1alpha1.RestoreTest, change func(client.Object, string) bool,
) error {
	before := test.DeepCopy()
	if !change(test, Finalizer) {
		return nil
	}
	return c.Patch(ctx, test, client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{}))
}

// Rejected reports whether the API server will never accept the object.
func Rejected(err error) bool {
	return apierrors.IsInvalid(err) || apierrors.IsForbidden(err) || apierrors.IsBadRequest(err)
}

// ScratchKey returns namespace and name of the scratch copy.
func ScratchKey(test *restoretestv1alpha1.RestoreTest) client.ObjectKey {
	return client.ObjectKey{Namespace: test.Namespace, Name: test.Name + "-restore"}
}

// Owns reports whether an object was made for this test.
func Owns(test *restoretestv1alpha1.RestoreTest, object client.Object) bool {
	return metav1.IsControlledBy(object, test) || object.GetLabels()[UIDLabel] == string(test.UID)
}
