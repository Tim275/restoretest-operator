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

// Package controller runs the restore tests: start, wait, check, clean up, repeat.
package controller

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/robfig/cron/v3"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	restoretestv1alpha1 "github.com/Tim275/restoretest-operator/api/v1alpha1"
	"github.com/Tim275/restoretest-operator/internal/restore"
)

const (
	pollInterval = 15 * time.Second
	minCheckTime = 10 * time.Minute // even if the restore took nearly all of the timeout
	maxParallel  = 10

	// generationAnnotation tells for which spec the scratch copy was started.
	generationAnnotation = "restoretest.timourhomelab.org/generation"
)

// RestoreTestReconciler reconciles a RestoreTest object
type RestoreTestReconciler struct {
	client.Client
	Engines restore.Engines
}

// +kubebuilder:rbac:groups=restoretest.timourhomelab.org,resources=restoretests,verbs=get;list;watch;patch
// +kubebuilder:rbac:groups=restoretest.timourhomelab.org,resources=restoretests/status,verbs=get;update
// +kubebuilder:rbac:groups=restoretest.timourhomelab.org,resources=restoretests/finalizers,verbs=update
// +kubebuilder:rbac:groups=postgresql.cnpg.io,resources=clusters,verbs=get;create;delete
// +kubebuilder:rbac:groups=postgresql.cnpg.io,resources=databases,verbs=list
// +kubebuilder:rbac:groups=k8s.mariadb.com,resources=mariadbs,verbs=get;create;delete
// +kubebuilder:rbac:groups=k8s.mariadb.com,resources=physicalbackups,verbs=get
// +kubebuilder:rbac:groups=k8s.mariadb.com,resources=databases,verbs=list
// +kubebuilder:rbac:groups=velero.io,resources=schedules,verbs=get
// +kubebuilder:rbac:groups=velero.io,resources=backups;datauploads;podvolumebackups,verbs=list
// +kubebuilder:rbac:groups=velero.io,resources=restores,verbs=get;create;delete
// +kubebuilder:rbac:groups=velero.io,resources=datadownloads,verbs=list;patch
// +kubebuilder:rbac:groups="",resources=namespaces,verbs=get;list;create;delete
// +kubebuilder:rbac:groups="",resources=persistentvolumes,verbs=list;patch
// +kubebuilder:rbac:groups="",resources=persistentvolumeclaims,verbs=list
// +kubebuilder:rbac:groups="",resources=pods,verbs=get;create
// +kubebuilder:rbac:groups=networking.k8s.io,resources=networkpolicies,verbs=get;create
// +kubebuilder:rbac:groups=storage.k8s.io,resources=storageclasses,verbs=get
// +kubebuilder:rbac:groups="",resources=pods/exec,verbs=get;create

// Reconcile looks at the cluster and does the next step of the test. Nothing is kept in memory,
// so the operator can be stopped at any time and goes on where it was.
func (r *RestoreTestReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var test restoretestv1alpha1.RestoreTest
	err := r.Get(ctx, req.NamespacedName, &test)
	if apierrors.IsNotFound(err) {
		forget(req.NamespacedName)
		return ctrl.Result{}, nil
	}
	if err != nil {
		return ctrl.Result{}, err
	}
	defer export(&test)

	engine := r.Engines.For(&test)
	deleted := !test.DeletionTimestamp.IsZero()
	if !deleted && !finished(&test) {
		return r.run(ctx, &test, engine)
	}

	removed, err := r.cleanUp(ctx, &test, engine)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !removed {
		return ctrl.Result{RequeueAfter: pollInterval}, nil
	}
	if deleted {
		return ctrl.Result{}, nil
	}
	return r.waitForSchedule(ctx, &test)
}

// run does the next step of a test that is not finished: start the restore, wait for it, check the data.
func (r *RestoreTestReconciler) run(
	ctx context.Context, test *restoretestv1alpha1.RestoreTest, engine restore.Engine,
) (ctrl.Result, error) {
	key := restore.ScratchKey(test)
	scratch := engine.Empty()
	err := r.Get(ctx, key, scratch)
	switch {
	case apierrors.IsNotFound(err):
		return r.start(ctx, test, engine)
	case meta.IsNoMatchError(err): // the operator for this kind of backup is not installed
		return r.fail(ctx, test, restoretestv1alpha1.ReasonNotRestorable, err.Error())
	case err != nil:
		return ctrl.Result{}, err
	}

	if !restore.Owns(test, scratch) {
		if ownedByDeletedTest(scratch, test) {
			return r.wait(ctx, test) // Kubernetes is about to remove it
		}
		return r.fail(ctx, test, restoretestv1alpha1.ReasonNameTaken, key.Name+" exists and does not belong to this test")
	}
	if scratch.GetAnnotations()[generationAnnotation] != generation(test) { // the spec was changed
		_, err := engine.Remove(ctx, test)
		return ctrl.Result{RequeueAfter: pollInterval}, err
	}

	created := scratch.GetCreationTimestamp().Time
	timeout := restore.Timeout(test)
	timeLeft := timeout - time.Since(created)
	readyAt, waitingFor := engine.Ready(scratch)
	if !readyAt.IsZero() {
		test.Status.RestoreDuration = &metav1.Duration{Duration: readyAt.Sub(created)}
		return r.check(ctx, test, engine, scratch, timeLeft)
	}
	if timeLeft < 0 {
		message := fmt.Sprintf("not ready after %s: %s", timeout, waitingFor)
		return r.fail(ctx, test, restoretestv1alpha1.ReasonTimeout, message)
	}
	return r.wait(ctx, test)
}

// start creates the scratch copy from the backup.
func (r *RestoreTestReconciler) start(
	ctx context.Context, test *restoretestv1alpha1.RestoreTest, engine restore.Engine,
) (ctrl.Result, error) {
	if test.Spec.Schedule != "" {
		if _, err := cron.ParseStandard(test.Spec.Schedule); err != nil {
			return r.fail(ctx, test, restoretestv1alpha1.ReasonInvalidSchedule, err.Error())
		}
	}

	err := r.create(ctx, test, engine)
	var notRestorable restore.NotRestorable
	if errors.As(err, &notRestorable) || restore.Rejected(err) {
		return r.fail(ctx, test, restoretestv1alpha1.ReasonNotRestorable, err.Error())
	}
	if err != nil {
		return ctrl.Result{}, err
	}
	return r.wait(ctx, test)
}

func (r *RestoreTestReconciler) create(
	ctx context.Context, test *restoretestv1alpha1.RestoreTest, engine restore.Engine,
) error {
	scratch, err := engine.Build(ctx, test)
	if err != nil {
		return err
	}
	key := restore.ScratchKey(test)
	scratch.SetNamespace(key.Namespace)
	scratch.SetName(key.Name)
	scratch.SetAnnotations(map[string]string{generationAnnotation: generation(test)})
	if err := engine.Prepare(ctx, test, scratch); err != nil {
		return err
	}
	return r.Create(ctx, scratch)
}

// check inspects the restored data and stores the result.
func (r *RestoreTestReconciler) check(
	ctx context.Context, test *restoretestv1alpha1.RestoreTest, engine restore.Engine, scratch client.Object,
	timeLeft time.Duration,
) (ctrl.Result, error) {
	checkCtx, cancel := context.WithTimeout(ctx, max(timeLeft, minCheckTime))
	defer cancel()
	result, err := engine.Inspect(checkCtx, test, scratch)
	if err != nil && timeLeft > 0 {
		return ctrl.Result{}, err // controller-runtime tries again
	}
	if err != nil {
		return r.fail(ctx, test, restoretestv1alpha1.ReasonCheckFailed, err.Error())
	}
	if problem := tooOld(test, result.BackupTime); problem != "" {
		result.Problems = append(result.Problems, problem)
	}
	if !result.BackupTime.IsZero() {
		test.Status.BackupTime = &metav1.Time{Time: result.BackupTime}
	}
	test.Status.Databases = result.Databases
	test.Status.Volumes = result.Volumes
	if len(result.Problems) > 0 {
		return r.fail(ctx, test, restoretestv1alpha1.ReasonCheckFailed, strings.Join(result.Problems, "; "))
	}
	return r.pass(ctx, test, result.Summary)
}

// tooOld returns a problem if the backup is older than the test allows.
func tooOld(test *restoretestv1alpha1.RestoreTest, backupTime time.Time) string {
	limit := test.Spec.MaxBackupAge
	if limit == nil {
		return ""
	}
	if backupTime.IsZero() {
		return "the age of the backup is unknown"
	}
	age := time.Since(backupTime)
	if age <= limit.Duration {
		return ""
	}
	return fmt.Sprintf("the backup is %s old, more than %s", age.Round(time.Minute), limit.Duration)
}

// cleanUp removes the scratch copy and then the finalizer, so that an idle test can always be deleted.
func (r *RestoreTestReconciler) cleanUp(
	ctx context.Context, test *restoretestv1alpha1.RestoreTest, engine restore.Engine,
) (bool, error) {
	removed, err := engine.Remove(ctx, test)
	if err != nil || !removed {
		return false, err
	}
	return true, restore.PatchFinalizer(ctx, r.Client, test, controllerutil.RemoveFinalizer)
}

// waitForSchedule sleeps until the next run is due and then opens it.
func (r *RestoreTestReconciler) waitForSchedule(
	ctx context.Context, test *restoretestv1alpha1.RestoreTest,
) (ctrl.Result, error) {
	schedule, err := cron.ParseStandard(test.Spec.Schedule)
	if err != nil || test.Status.LastRunTime == nil {
		return ctrl.Result{}, nil // no schedule, or start has already reported the error
	}
	due := schedule.Next(test.Status.LastRunTime.UTC())
	if due.IsZero() {
		return ctrl.Result{}, nil
	}
	if left := time.Until(due); left > 0 {
		return ctrl.Result{RequeueAfter: left}, nil
	}
	return r.wait(ctx, test)
}

func generation(test *restoretestv1alpha1.RestoreTest) string {
	return strconv.FormatInt(test.Generation, 10)
}

// ownedByDeletedTest reports whether the scratch copy belongs to an earlier test of the same name.
func ownedByDeletedTest(scratch client.Object, test *restoretestv1alpha1.RestoreTest) bool {
	owner := metav1.GetControllerOf(scratch)
	return owner != nil && owner.Kind == "RestoreTest" && owner.Name == test.Name && owner.UID != test.UID
}

// SetupWithManager sets up the controller with the Manager. It does not watch the scratch copies,
// because it would not start in a cluster without the CRDs of every database operator.
func (r *RestoreTestReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&restoretestv1alpha1.RestoreTest{}).
		Named("restoretest").
		WithOptions(controller.Options{MaxConcurrentReconciles: maxParallel}).
		Complete(r)
}
