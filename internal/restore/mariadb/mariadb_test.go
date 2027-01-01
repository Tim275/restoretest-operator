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

package mariadb_test

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	utilexec "k8s.io/client-go/util/exec"
	"sigs.k8s.io/controller-runtime/pkg/client"

	restoretestv1alpha1 "github.com/Tim275/restoretest-operator/api/v1alpha1"
	"github.com/Tim275/restoretest-operator/internal/restore"
	"github.com/Tim275/restoretest-operator/internal/restore/mariadb"
	"github.com/Tim275/restoretest-operator/internal/testenv"
)

const late = 31 * time.Minute // later than the time limit

// fixture returns an object of the mariadb-operator that is two days old and ready.
func fixture(kind, name string, spec map[string]any) *unstructured.Unstructured {
	object := testenv.Object("k8s.mariadb.com/v1alpha1", kind, name, spec)
	object.SetCreationTimestamp(testenv.Ago(48 * time.Hour))
	setReady(object, metav1.ConditionTrue, time.Now())
	return object
}

func setReady(object *unstructured.Unstructured, status metav1.ConditionStatus, at time.Time) {
	object.Object["status"] = map[string]any{"conditions": []any{map[string]any{
		"type": "Ready", "status": string(status), "reason": "Test", "message": "Restoring backup",
		"lastTransitionTime": at.UTC().Format(time.RFC3339),
	}}}
}

func database(object, name, source string) *unstructured.Unstructured {
	spec := map[string]any{"mariaDbRef": map[string]any{"name": source}}
	if name != "" {
		spec["name"] = name
	}
	return fixture("Database", object, spec)
}

// env is a fake cluster with the server "source" that has the PhysicalBackup "backup".
type env struct {
	*testenv.Env
	sql *testenv.SQL
}

func setup(t *testing.T, change func(*restoretestv1alpha1.RestoreTestSpec), objects ...client.Object) *env {
	t.Helper()
	source := fixture("MariaDB", "source", map[string]any{
		"image": "mariadb:12", "replicas": int64(3), "galera": map[string]any{"enabled": true},
		"metrics":                  map[string]any{"enabled": true},
		"myCnf":                    "[mariadb]",
		"myCnfConfigMapKeyRef":     map[string]any{"name": "mariadb-config"},
		"rootPasswordSecretKeyRef": map[string]any{"name": "root", "key": "password"},
		"resources":                map[string]any{"limits": map[string]any{"memory": "1Gi"}},
		"storage":                  map[string]any{"size": "10Gi", "storageClassName": "retain"},
	})
	backup := fixture("PhysicalBackup", "backup", map[string]any{
		"mariaDbRef": map[string]any{"name": "source"},
		"resources":  map[string]any{"limits": map[string]any{"memory": "512Mi"}},
	})
	sql := &testenv.SQL{
		Restored: map[string]string{"nextcloud": "144 3890", "uptime_kuma": "28 79317"},
		Broken:   map[string]error{}, Checked: map[string]string{},
	}
	engines := func(c client.Client) restore.Engines {
		return restore.Engines{MariaDB: mariadb.Engine{Client: c, Exec: sql.Exec, OperatorNamespace: "mariadb-operator"}}
	}
	spec := restoretestv1alpha1.RestoreTestSpec{PhysicalBackup: "backup", StorageClass: "delete"}
	if change != nil {
		change(&spec)
	}
	return &env{Env: testenv.New(t, engines, spec, append(objects, source, backup)...), sql: sql}
}

// server returns the scratch server, or nil if there is none.
func (e *env) server() *unstructured.Unstructured {
	e.T.Helper()
	scratch := testenv.Object("k8s.mariadb.com/v1alpha1", "MariaDB", "", nil)
	if !e.Scratch(scratch) {
		return nil
	}
	return scratch
}

// age makes the scratch server look as if it was created some time ago and got the status a minute later.
func (e *env) age(age time.Duration, status metav1.ConditionStatus) {
	e.T.Helper()
	scratch := e.server()
	scratch.SetCreationTimestamp(testenv.Ago(age))
	setReady(scratch, status, testenv.Ago(age-time.Minute).Time)
	e.Save(scratch)
}

func TestPassesAndCleansUp(t *testing.T) {
	e := setup(t, nil, database("nextcloud", "", "source"), database("kuma", "uptime_kuma", "source"))
	e.Reconcile()
	e.Want(restoretestv1alpha1.ReasonRestoring)

	want := map[string]any{
		"image": "mariadb:12", "myCnf": "[mariadb]",
		"rootPasswordSecretKeyRef": map[string]any{"name": "root", "key": "password"},
		"resources":                map[string]any{"limits": map[string]any{"memory": "1Gi"}},
		"storage": map[string]any{
			"size": "10Gi", "storageClassName": "delete",
			"pvcRetentionPolicy": map[string]any{"whenDeleted": "Delete", "whenScaled": "Delete"},
		},
		"bootstrapFrom": map[string]any{
			"backupRef":  map[string]any{"kind": "PhysicalBackup", "name": "backup"},
			"restoreJob": map[string]any{"resources": map[string]any{"limits": map[string]any{"memory": "512Mi"}}},
		},
	}
	if got := e.server().Object["spec"]; !reflect.DeepEqual(got, want) {
		t.Errorf("scratch spec = %v\nwant %v", got, want)
	}
	var policy networkingv1.NetworkPolicy
	if !e.Scratch(&policy) {
		t.Fatal("no network policy")
	}
	if policy.Spec.PodSelector.MatchLabels["app.kubernetes.io/instance"] != testenv.ScratchKey.Name || len(policy.Spec.Ingress) != 1 ||
		policy.Spec.Ingress[0].From[0].NamespaceSelector.MatchLabels[corev1.LabelMetadataName] != "mariadb-operator" {
		t.Errorf("policy = %+v, want only the operator to reach the database", policy.Spec)
	}

	e.age(2*time.Minute, metav1.ConditionFalse)
	e.Reconcile()
	e.Want(restoretestv1alpha1.ReasonRestoring)
	e.age(5*time.Minute, metav1.ConditionTrue)
	e.Reconcile()
	status := e.Want(restoretestv1alpha1.ReasonPassed)
	if got := status.Conditions[0].Message; got != "2 databases, 172 tables, 83207 rows" {
		t.Errorf("message = %q", got)
	}
	if status.RestoreDuration.Round(time.Second) != time.Minute {
		t.Errorf("duration = %s, want 1m", status.RestoreDuration.Duration)
	}
	e.Reconcile()
	if e.server() != nil {
		t.Error("scratch copy is still there")
	}
}

func TestFindsProblems(t *testing.T) {
	unready := database("unready", "", "source")
	setReady(unready, metav1.ConditionFalse, time.Now())
	fresh := database("fresh", "", "source")
	fresh.SetCreationTimestamp(metav1.Now())

	for name, tc := range map[string]struct {
		managed  []client.Object
		restored map[string]string
		checked  map[string]string
		broken   map[string]error
		want     string
	}{
		"missing, but not those of others or too young": {
			managed: []client.Object{
				database("wiki", "", "source"), database("other", "", "elsewhere"), unready, fresh,
			},
			want: "wiki is missing",
		},
		"empty": {
			managed:  []client.Object{database("nextcloud", "", "source")},
			restored: map[string]string{"nextcloud": "144 0", "uptime_kuma": "28 79317"},
			want:     "nextcloud is empty",
		},
		"nothing at all": {restored: map[string]string{}, want: "there is no data in any database"},
		"corrupt table": {
			checked: map[string]string{"nextcloud": "nextcloud.oc_users\nWarning  : InnoDB: Index 'x'\nerror    : Corrupt\n"},
			want:    "nextcloud: nextcloud.oc_users Warning : InnoDB: Index 'x' error : Corrupt",
		},
		"unreadable table": {
			broken: map[string]error{"uptime_kuma": utilexec.CodeExitError{Err: errors.New("ERROR 1932 (42S02) gone"), Code: 1}},
			want:   "uptime_kuma: ERROR 1932 (42S02) gone",
		},
	} {
		t.Run(name, func(t *testing.T) {
			e := setup(t, nil, tc.managed...)
			e.sql.Checked = tc.checked
			if tc.restored != nil {
				e.sql.Restored = tc.restored
			}
			if tc.broken != nil {
				e.sql.Broken = tc.broken
			}
			e.Reconcile()
			e.age(5*time.Minute, metav1.ConditionTrue)
			e.Reconcile()
			if got := e.Want(restoretestv1alpha1.ReasonCheckFailed).Conditions[0].Message; got != tc.want {
				t.Errorf("message = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestBackupTime(t *testing.T) {
	e := setup(t, nil)
	e.sql.Started = "2027-01-01 09:15:00"
	e.Reconcile()
	e.age(5*time.Minute, metav1.ConditionTrue)
	e.Reconcile()
	want := time.Date(2027, 1, 1, 9, 15, 0, 0, time.UTC)
	if got := e.Want(restoretestv1alpha1.ReasonPassed).BackupTime; !got.Equal(&metav1.Time{Time: want}) {
		t.Errorf("backup time = %s, want %s", got, want)
	}
}

func TestNoteIsNoProblem(t *testing.T) {
	e := setup(t, nil)
	e.sql.Checked["nextcloud"] = "nextcloud.cache\nnote     : The storage engine for the table doesn't support check\n"
	e.Reconcile()
	e.age(5*time.Minute, metav1.ConditionTrue)
	e.Reconcile()
	e.Want(restoretestv1alpha1.ReasonPassed)
}

func TestLostConnectionIsNotAResult(t *testing.T) {
	// the client always exits with 1
	e := setup(t, nil)
	e.sql.Broken["nextcloud"] = utilexec.CodeExitError{Err: errors.New("ERROR 2002 (HY000): Can't connect to local server"), Code: 1}
	e.Reconcile()
	e.age(5*time.Minute, metav1.ConditionTrue)
	if _, err := e.TryReconcile(); err == nil {
		t.Error("want an error, so that the check is retried")
	}
	e.Want(restoretestv1alpha1.ReasonRestoring)
	e.age(late, metav1.ConditionTrue)
	e.Reconcile()
	e.Want(restoretestv1alpha1.ReasonCheckFailed)
}

func TestTimeoutNamesTheReason(t *testing.T) {
	e := setup(t, nil)
	e.Reconcile()
	e.age(late, metav1.ConditionFalse)
	e.Reconcile()
	if got := e.Want(restoretestv1alpha1.ReasonTimeout).Conditions[0].Message; !strings.Contains(got, "Restoring backup") {
		t.Errorf("message = %q, want what it was waiting for", got)
	}
}

func TestNotRestorable(t *testing.T) {
	orphan := fixture("PhysicalBackup", "orphan", map[string]any{"mariaDbRef": map[string]any{"name": "gone"}})
	for name, change := range map[string]func(*restoretestv1alpha1.RestoreTestSpec){
		"unknown backup":       func(spec *restoretestv1alpha1.RestoreTestSpec) { spec.PhysicalBackup = "typo" },
		"source is gone":       func(spec *restoretestv1alpha1.RestoreTestSpec) { spec.PhysicalBackup = "orphan" },
		"volume would be kept": func(spec *restoretestv1alpha1.RestoreTestSpec) { spec.StorageClass = "" },
	} {
		t.Run(name, func(t *testing.T) {
			e := setup(t, change, orphan.DeepCopy())
			e.Reconcile()
			e.Want(restoretestv1alpha1.ReasonNotRestorable)
			if e.server() != nil {
				t.Error("started a restore that cannot work")
			}
		})
	}
}

func TestMissingOperatorIsReported(t *testing.T) {
	e := setup(t, func(spec *restoretestv1alpha1.RestoreTestSpec) { spec.Schedule = "0 4 * * *" })
	e.Intercept.Get = func(
		ctx context.Context, c client.WithWatch, key client.ObjectKey, object client.Object, options ...client.GetOption,
	) error {
		if kind := object.GetObjectKind().GroupVersionKind(); kind.Group == "k8s.mariadb.com" {
			return &meta.NoKindMatchError{GroupKind: kind.GroupKind(), SearchedVersions: []string{kind.Version}}
		}
		return c.Get(ctx, key, object, options...)
	}
	e.Reconcile()
	e.Want(restoretestv1alpha1.ReasonNotRestorable)
	if e.Reconcile().RequeueAfter == 0 {
		t.Error("the schedule must go on")
	}
}
