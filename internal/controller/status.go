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

package controller

import (
	"context"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	restoretestv1alpha1 "github.com/Tim275/restoretest-operator/api/v1alpha1"
	"github.com/Tim275/restoretest-operator/internal/restore"
)

// maxMessage is what the API server accepts as message of a condition.
const maxMessage = 32768

// finished reports whether the test has a result for its current spec.
func finished(test *restoretestv1alpha1.RestoreTest) bool {
	verified := meta.FindStatusCondition(test.Status.Conditions, restoretestv1alpha1.ConditionVerified)
	return verified != nil && verified.Status != metav1.ConditionUnknown && verified.ObservedGeneration == test.Generation
}

func (r *RestoreTestReconciler) wait(ctx context.Context, test *restoretestv1alpha1.RestoreTest) (ctrl.Result, error) {
	test.Status.RestoreDuration = nil
	test.Status.BackupTime = nil
	test.Status.Databases = nil
	test.Status.Volumes = nil
	message := "restoring into " + restore.ScratchKey(test).Name
	err := r.report(ctx, test, metav1.ConditionUnknown, restoretestv1alpha1.ReasonRestoring, message)
	return ctrl.Result{RequeueAfter: pollInterval}, err
}

func (r *RestoreTestReconciler) pass(
	ctx context.Context, test *restoretestv1alpha1.RestoreTest, message string,
) (ctrl.Result, error) {
	now := metav1.Now()
	test.Status.LastRunTime = &now
	test.Status.LastSuccessTime = &now
	return ctrl.Result{}, r.report(ctx, test, metav1.ConditionTrue, restoretestv1alpha1.ReasonPassed, message)
}

func (r *RestoreTestReconciler) fail(
	ctx context.Context, test *restoretestv1alpha1.RestoreTest, reason, message string,
) (ctrl.Result, error) {
	now := metav1.Now()
	test.Status.LastRunTime = &now
	return ctrl.Result{}, r.report(ctx, test, metav1.ConditionFalse, reason, message)
}

// report stores the result. The change of the status triggers the next Reconcile, which cleans up.
func (r *RestoreTestReconciler) report(
	ctx context.Context, test *restoretestv1alpha1.RestoreTest, status metav1.ConditionStatus, reason, message string,
) error {
	if len(message) > maxMessage {
		message = message[:maxMessage]
	}
	changed := meta.SetStatusCondition(&test.Status.Conditions, metav1.Condition{
		Type:               restoretestv1alpha1.ConditionVerified,
		Status:             status,
		Reason:             reason,
		Message:            message,
		ObservedGeneration: test.Generation,
	})
	if !changed {
		return nil
	}
	logf.FromContext(ctx).Info("Restore test changed", "reason", reason, "message", message)
	return r.Status().Update(ctx, test)
}
