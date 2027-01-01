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

package controller_test

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	cnpgv1 "github.com/cloudnative-pg/api/pkg/api/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilexec "k8s.io/client-go/util/exec"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/metrics"

	restoretestv1alpha1 "github.com/Tim275/restoretest-operator/api/v1alpha1"
	"github.com/Tim275/restoretest-operator/internal/testenv"
)

const (
	late = 31 * time.Minute // later than the time limit

	// what the API server accepts as message of a condition
	maxMessage = 32768
)

func TestPassedRunCleansUp(t *testing.T) {
	e := testenv.NewPostgres(t, nil)

	if e.Reconcile().RequeueAfter == 0 {
		t.Error("a running restore must be looked at again")
	}
	e.Want(restoretestv1alpha1.ReasonRestoring)
	if e.Cluster() == nil {
		t.Fatal("no scratch cluster")
	}

	e.Age(5*time.Minute, true)
	e.Reconcile()
	status := e.Want(restoretestv1alpha1.ReasonPassed)
	if status.RestoreDuration.Round(time.Second) != 3*time.Minute {
		t.Errorf("duration = %s, want 3m", status.RestoreDuration.Duration)
	}

	e.Reconcile()
	if e.Cluster() != nil {
		t.Error("scratch cluster is still there")
	}
	e.Reconcile()
	if e.Cluster() != nil {
		t.Error("a finished test started again")
	}
}

func TestFailedCheck(t *testing.T) {
	sqlError := utilexec.CodeExitError{Err: errors.New("relation does not exist"), Code: 1}
	for name, tc := range map[string]struct {
		output string
		err    error
	}{
		"empty database": {output: "0\n"},
		"not a number":   {output: "n8n\n"},
		"sql error":      {err: sqlError},
	} {
		t.Run(name, func(t *testing.T) {
			e := testenv.NewPostgres(t, nil)
			e.SQL.Output, e.SQL.Err = tc.output, tc.err
			e.Reconcile()
			e.Age(5*time.Minute, true)
			e.Reconcile()
			e.Want(restoretestv1alpha1.ReasonCheckFailed)
			e.Reconcile()
			if e.Cluster() != nil {
				t.Error("scratch cluster is still there")
			}
		})
	}
}

func TestLostConnectionIsNotAResult(t *testing.T) {
	lost := utilexec.CodeExitError{Err: errors.New("connection refused"), Code: 2}
	for _, step := range []string{"", "n8n"} { // the list, one of the databases
		e := testenv.NewPostgres(t, nil)
		e.SQL.Broken[step] = lost
		e.Reconcile()
		e.Age(5*time.Minute, true)
		if _, err := e.TryReconcile(); err == nil {
			t.Error("want an error, so that the check is retried")
		}
		e.Want(restoretestv1alpha1.ReasonRestoring)
		delete(e.SQL.Broken, step)
		e.Reconcile()
		e.Want(restoretestv1alpha1.ReasonPassed)
	}
}

func TestNoConnectionIsRetriedUntilTimeout(t *testing.T) {
	e := testenv.NewPostgres(t, nil)
	e.SQL.Err = utilexec.CodeExitError{Err: errors.New("connection refused"), Code: 2}
	e.Reconcile()
	e.Age(5*time.Minute, true)
	if _, err := e.TryReconcile(); err == nil {
		t.Error("want an error, so that the check is retried")
	}
	e.Want(restoretestv1alpha1.ReasonRestoring)
	e.Age(late, true)
	e.Reconcile()
	e.Want(restoretestv1alpha1.ReasonCheckFailed)
}

func TestForbiddenListDoesNotKeepTheScratchCluster(t *testing.T) {
	e := testenv.NewPostgres(t, nil)
	e.Intercept.List = func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error {
		return errors.New("databases is forbidden")
	}
	e.Reconcile()
	e.Age(late, true)
	e.Reconcile()
	e.Want(restoretestv1alpha1.ReasonCheckFailed)
	e.Reconcile()
	if e.Cluster() != nil {
		t.Error("scratch cluster is still there")
	}
}

func TestLongMessageIsCut(t *testing.T) {
	e := testenv.NewPostgres(t, nil)
	e.SQL.Err = utilexec.CodeExitError{Err: errors.New(strings.Repeat("x", 2*maxMessage)), Code: 1}
	e.Reconcile()
	e.Age(5*time.Minute, true)
	e.Reconcile()
	if got := len(e.Want(restoretestv1alpha1.ReasonCheckFailed).Conditions[0].Message); got != maxMessage {
		t.Errorf("message has %d bytes, the API server takes %d", got, maxMessage)
	}
}

func TestTimeout(t *testing.T) {
	e := testenv.NewPostgres(t, nil)
	e.Reconcile()
	e.Age(29*time.Minute, false)
	e.Reconcile()
	e.Want(restoretestv1alpha1.ReasonRestoring)
	e.Age(late, false)
	e.Reconcile()
	e.Want(restoretestv1alpha1.ReasonTimeout)
	e.Reconcile()
	if e.Cluster() != nil {
		t.Error("scratch cluster is still there")
	}
}

func TestLateRestoreIsStillChecked(t *testing.T) {
	e := testenv.NewPostgres(t, nil)
	e.Reconcile()
	e.Age(late, true)
	e.Reconcile()
	e.Want(restoretestv1alpha1.ReasonPassed)
}

func TestOwnTimeout(t *testing.T) {
	e := testenv.NewPostgres(t, func(spec *restoretestv1alpha1.RestoreTestSpec) {
		spec.Timeout = &metav1.Duration{Duration: 2 * time.Hour}
	})
	e.Reconcile()
	e.Age(late, false)
	e.Reconcile()
	e.Want(restoretestv1alpha1.ReasonRestoring)
	e.Age(2*time.Hour+time.Minute, false)
	e.Reconcile()
	e.Want(restoretestv1alpha1.ReasonTimeout)
}

// The time for the check is over, but there must be time left to store the result.
func TestEndlessCheckIsStopped(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := testenv.NewPostgres(t, nil)
		e.SQL.Wait = true
		e.Intercept.SubResourceUpdate = func(
			ctx context.Context, c client.Client, name string, object client.Object, options ...client.SubResourceUpdateOption,
		) error {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return c.SubResource(name).Update(ctx, object, options...)
		}
		e.Reconcile()
		e.Age(late, true)
		e.Reconcile()
		e.Want(restoretestv1alpha1.ReasonCheckFailed)
	})
}

func TestBackupAge(t *testing.T) {
	ago := func(age time.Duration) string { return strconv.FormatInt(time.Now().Add(-age).Unix(), 10) }
	day := &metav1.Duration{Duration: 26 * time.Hour}
	for name, tc := range map[string]struct {
		limit   *metav1.Duration
		started string
		problem string
	}{
		"young":             {limit: day, started: ago(time.Hour)},
		"old":               {limit: day, started: ago(30 * time.Hour), problem: "the backup is 30h0m0s old, more than 26h0m0s"},
		"unknown":           {limit: day, problem: "the age of the backup is unknown"},
		"old, no limit":     {started: ago(30 * time.Hour)},
		"unknown, no limit": {},
	} {
		t.Run(name, func(t *testing.T) {
			e := testenv.NewPostgres(t, func(spec *restoretestv1alpha1.RestoreTestSpec) { spec.MaxBackupAge = tc.limit })
			e.SQL.Started = tc.started
			e.Reconcile()
			e.Age(5*time.Minute, true)
			e.Reconcile()
			reason := restoretestv1alpha1.ReasonPassed
			if tc.problem != "" {
				reason = restoretestv1alpha1.ReasonCheckFailed
			}
			status := e.Want(reason)
			if tc.problem != "" && status.Conditions[0].Message != tc.problem {
				t.Errorf("message = %q, want %q", status.Conditions[0].Message, tc.problem)
			}
			if known := status.BackupTime != nil; known != (tc.started != "") {
				t.Errorf("backup time = %v", status.BackupTime)
			}
		})
	}
}

func daily(spec *restoretestv1alpha1.RestoreTestSpec) { spec.Schedule = "0 4 * * *" }

func TestScheduleStartsNextRun(t *testing.T) {
	e := testenv.NewPostgres(t, daily)
	e.Reconcile() // the first run starts at once
	e.Age(5*time.Minute, true)
	e.Reconcile()
	e.Want(restoretestv1alpha1.ReasonPassed)
	e.Reconcile()

	result := e.Reconcile()
	due := time.Now().Add(result.RequeueAfter).Round(time.Minute).UTC()
	if due.Hour() != 4 || due.Minute() != 0 || e.Cluster() != nil {
		t.Fatalf("next run at %s, want 04:00 and nothing before", due)
	}

	e.Change(func(test *restoretestv1alpha1.RestoreTest) {
		test.Status.LastRunTime = new(testenv.Ago(25 * time.Hour))
	})
	e.Reconcile()
	e.Want(restoretestv1alpha1.ReasonRestoring)
	e.Reconcile()
	if e.Cluster() == nil {
		t.Error("the run that is due did not start")
	}
}

func TestInvalidSchedule(t *testing.T) {
	e := testenv.NewPostgres(t, func(spec *restoretestv1alpha1.RestoreTestSpec) { spec.Schedule = "every night" })
	e.Reconcile()
	e.Want(restoretestv1alpha1.ReasonInvalidSchedule)
	if e.Reconcile().RequeueAfter != 0 || e.Cluster() != nil {
		t.Error("a test with a broken schedule must not run")
	}
}

func TestChangedSpecStartsOver(t *testing.T) {
	e := testenv.NewPostgres(t, nil)
	e.Reconcile()
	e.Change(func(test *restoretestv1alpha1.RestoreTest) { test.Spec.Database, test.Generation = "keycloak", 1 })
	e.Reconcile()
	if e.Cluster() != nil {
		t.Fatal("the scratch cluster of the old spec is still there")
	}
	e.Reconcile()
	e.Age(5*time.Minute, true)
	e.Reconcile()
	e.Want(restoretestv1alpha1.ReasonPassed)
	e.Reconcile()
	e.Change(func(test *restoretestv1alpha1.RestoreTest) { test.Generation = 2 })
	e.Reconcile()
	e.Want(restoretestv1alpha1.ReasonRestoring)
}

// metric returns a metric of the test, or -1 if there is none.
func metric(t *testing.T, name string) float64 {
	t.Helper()
	families, err := metrics.Registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range families {
		if family.GetName() == name {
			return family.GetMetric()[0].GetGauge().GetValue()
		}
	}
	return -1
}

func TestMetrics(t *testing.T) {
	e := testenv.NewPostgres(t, daily)
	e.SQL.Output = "0\n"
	e.Reconcile()
	e.Age(5*time.Minute, true)
	e.Reconcile()
	if got := metric(t, "restoretest_passed"); got != 0 {
		t.Errorf("passed = %v after a failed check", got)
	}
	if got := metric(t, "restoretest_last_success_timestamp_seconds"); got != 0 {
		t.Errorf("last success = %v, want 0 without any", got)
	}

	e.SQL.Output = "3\n"
	e.Change(func(test *restoretestv1alpha1.RestoreTest) { test.Generation = 1 })
	e.Reconcile() // removes the old scratch cluster
	e.Reconcile() // starts a new one
	e.Age(5*time.Minute, true)
	e.Reconcile()
	e.Want(restoretestv1alpha1.ReasonPassed)
	if metric(t, "restoretest_passed") != 1 || metric(t, "restoretest_last_success_timestamp_seconds") <= 0 {
		t.Error("the metrics do not show the passed test")
	}

	e.Drop(e.Current())
	e.Reconcile()
	if got := metric(t, "restoretest_passed"); got != -1 {
		t.Errorf("passed = %v, want no metrics of a deleted test", got)
	}
}

func scratchCluster(owners ...metav1.OwnerReference) *cnpgv1.Cluster {
	return &cnpgv1.Cluster{ObjectMeta: metav1.ObjectMeta{
		Namespace: testenv.ScratchKey.Namespace, Name: testenv.ScratchKey.Name, OwnerReferences: owners,
	}}
}

func TestRecreatedTestWaitsForOldScratchCluster(t *testing.T) {
	old := scratchCluster(metav1.OwnerReference{
		APIVersion: restoretestv1alpha1.SchemeGroupVersion.String(), Kind: "RestoreTest",
		Name: testenv.Name, UID: "old-uid", Controller: new(true),
	})
	e := testenv.NewPostgres(t, nil, old)
	if e.Reconcile().RequeueAfter == 0 {
		t.Error("the new test must wait until the old scratch cluster is gone")
	}
	e.Want(restoretestv1alpha1.ReasonRestoring)
	e.Drop(old)
	e.Reconcile()
	if scratch := e.Cluster(); scratch == nil || scratch.OwnerReferences[0].UID != testenv.UID {
		t.Errorf("scratch = %+v, want a new one", scratch)
	}
}

func TestForeignClusterIsNeverDeleted(t *testing.T) {
	e := testenv.NewPostgres(t, nil, scratchCluster())
	e.Reconcile()
	e.Want(restoretestv1alpha1.ReasonNameTaken)
	e.Reconcile()
	if e.Cluster() == nil {
		t.Error("deleted a cluster that belongs to someone else")
	}
}
