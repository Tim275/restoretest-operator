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

package velero_test

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	restoretestv1alpha1 "github.com/Tim275/restoretest-operator/api/v1alpha1"
	"github.com/Tim275/restoretest-operator/internal/restore"
	"github.com/Tim275/restoretest-operator/internal/restore/velero"
	"github.com/Tim275/restoretest-operator/internal/testenv"
)

const (
	v1       = "velero.io/v1"
	v2alpha1 = "velero.io/v2alpha1"

	late = 31 * time.Minute // later than the time limit
)

// fixture returns an object of Velero.
func fixture(apiVersion, kind, name string, labels map[string]string, spec, status map[string]any) *unstructured.Unstructured {
	object := testenv.Object(apiVersion, kind, name, spec)
	object.SetLabels(labels)
	object.Object["status"] = status
	return object
}

func backup(name string, age time.Duration, phase string, status map[string]any, namespaces ...string) client.Object {
	included := make([]any, 0, len(namespaces))
	for _, namespace := range namespaces {
		included = append(included, namespace)
	}
	status["phase"] = phase
	status["startTimestamp"] = testenv.Ago(age).UTC().Format(time.RFC3339)
	object := fixture(v1, "Backup", name, map[string]string{"velero.io/schedule-name": "nightly"},
		map[string]any{"includedNamespaces": included}, status)
	object.SetUID(types.UID("uid-" + name))
	// Velero has read them from the bucket again, in another order
	object.SetCreationTimestamp(testenv.Ago(1000*time.Hour - age))
	return object
}

func uploaded(backup, namespace, claim string, bytes int64) client.Object {
	return fixture(v2alpha1, "DataUpload", backup+"-"+claim, map[string]string{"velero.io/backup-uid": "uid-" + backup},
		map[string]any{"sourceNamespace": namespace, "sourcePVC": claim},
		map[string]any{"phase": "Completed", "progress": map[string]any{"bytesDone": bytes}})
}

func namespace(name, uid string) *corev1.Namespace {
	return &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
		Name: name, UID: types.UID("uid-" + name), Labels: map[string]string{restore.UIDLabel: uid},
	}}
}

func retained(name, claimNamespace, claim string) *corev1.PersistentVolume {
	return &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: name, CreationTimestamp: metav1.Now()},
		Spec: corev1.PersistentVolumeSpec{
			PersistentVolumeReclaimPolicy: corev1.PersistentVolumeReclaimRetain,
			ClaimRef:                      &corev1.ObjectReference{Namespace: claimNamespace, Name: claim},
		},
	}
}

// env is a fake cluster with the schedule "nightly".
type env struct{ *testenv.Env }

func engines(c client.Client) restore.Engines {
	return restore.Engines{Velero: velero.Engine{Client: c}}
}

func setup(t *testing.T, change func(*restoretestv1alpha1.RestoreTestSpec), objects ...client.Object) *env {
	t.Helper()
	spec := restoretestv1alpha1.RestoreTestSpec{VeleroSchedule: "nightly"}
	if change != nil {
		change(&spec)
	}
	schedule := testenv.Object(v1, "Schedule", "nightly", nil)
	return &env{testenv.New(t, engines, spec, append(objects, schedule)...)}
}

// twoVolumes is a schedule with an old, a broken and a current backup of two volumes.
func twoVolumes() []client.Object {
	operations := func() map[string]any { return map[string]any{"backupItemOperationsAttempted": int64(2)} }
	return []client.Object{
		backup("old", 48*time.Hour, "Completed", operations(), "wiki", "git"),
		backup("current", 24*time.Hour, "Completed", operations(), "wiki", "git"),
		backup("broken", time.Hour, "PartiallyFailed", operations(), "wiki", "git"),
		uploaded("old", "wiki", "data", 1), uploaded("current", "wiki", "data", 800), uploaded("current", "git", "repos", 200),
	}
}

// restore returns the Restore of the test, or nil if there is none.
func (e *env) restore() *unstructured.Unstructured {
	e.T.Helper()
	running := testenv.Object(v1, "Restore", "", nil)
	if !e.Scratch(running) {
		return nil
	}
	return running
}

// velero does what Velero does: sets the phase and creates the downloads.
func (e *env) velero(phase string, items int64, downloads map[string]string) {
	e.T.Helper()
	running := e.restore()
	running.Object["status"] = map[string]any{
		"phase": phase, "progress": map[string]any{"itemsRestored": items},
		"completionTimestamp": running.GetCreationTimestamp().Add(time.Minute).UTC().Format(time.RFC3339),
	}
	e.Save(running)
	for claim, state := range downloads {
		namespace, name, _ := strings.Cut(claim, "/")
		phase, bytes, _ := strings.Cut(state, " ")
		size := map[string]int64{"": 0, "200": 200, "199": 199, "800": 800}[bytes]
		e.Add(fixture(v2alpha1, "DataDownload", "download-"+name,
			map[string]string{"velero.io/restore-name": testenv.ScratchKey.Name},
			map[string]any{"sourceNamespace": namespace, "targetVolume": map[string]any{"pvc": name}},
			map[string]any{"phase": phase, "progress": map[string]any{"bytesDone": size}}))
	}
}

func (e *env) ageRestore(ago time.Duration) {
	e.T.Helper()
	running := e.restore()
	running.SetCreationTimestamp(testenv.Ago(ago))
	e.Save(running)
}

func TestPassesAndCleansUp(t *testing.T) {
	production := retained("production", "wiki", "data")
	e := setup(t, nil, append(twoVolumes(), production)...)
	e.Reconcile()
	e.Want(restoretestv1alpha1.ReasonRestoring)

	spec := e.restore().Object["spec"].(map[string]any)
	if spec["backupName"] != "current" {
		t.Errorf("restores %v, want the last complete backup", spec["backupName"])
	}
	if got := spec["includedResources"].([]any); len(got) != 1 || got[0] != "persistentvolumeclaims" {
		t.Errorf("restores %v, want nothing that could start or point to the storage of the source", got)
	}
	if got := spec["namespaceMapping"].(map[string]any); got["wiki"] != "nightly-restore-wiki" || got["git"] != "nightly-restore-git" {
		t.Errorf("mapping = %v, want namespaces of its own", got)
	}
	if got := e.Current().Finalizers; len(got) != 1 {
		t.Fatalf("finalizers = %v, want one before there is data", got)
	}

	e.ageRestore(5 * time.Minute)
	e.velero("WaitingForPluginOperations", 4, nil)
	e.Reconcile()
	e.Want(restoretestv1alpha1.ReasonRestoring)
	e.velero("Completed", 4, map[string]string{"wiki/data": "Completed 800", "git/repos": "Completed 200"})
	e.Reconcile()
	status := e.Want(restoretestv1alpha1.ReasonPassed)
	if got := status.Conditions[0].Message; got != "2 volumes, 1000 bytes from current" {
		t.Errorf("message = %q", got)
	}
	if len(status.Volumes) != 2 || status.RestoreDuration.Duration != time.Minute {
		t.Errorf("status = %+v, want both volumes and 1m", status)
	}

	// Velero gives the restored volume the policy of the saved one
	restored := retained("restored", "nightly-restore-wiki", "data")
	e.Add(restored)
	e.Reconcile()
	if !e.Exists(restored) || restored.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimDelete {
		t.Error("the restored volume would stay")
	}
	if e.Exists(namespace("nightly-restore-wiki", "")) || e.Exists(namespace("nightly-restore-git", "")) {
		t.Error("namespaces are still there")
	}
	e.Reconcile()
	if e.restore() == nil {
		t.Error("the restore is gone before its volume")
	}
	e.Drop(restored) // the storage does this
	e.Reconcile()
	if e.restore() != nil {
		t.Error("the restore is still there")
	}
	e.Reconcile()
	if got := e.Current().Finalizers; len(got) != 0 {
		t.Errorf("finalizers = %v, want none, the test could not be deleted without the operator", got)
	}
	e.Reconcile()
	e.Want(restoretestv1alpha1.ReasonPassed)
	if !e.Exists(production) || production.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimRetain {
		t.Error("touched a volume of somebody else")
	}
}

func TestFindsProblems(t *testing.T) {
	for name, tc := range map[string]struct {
		phase     string
		downloads map[string]string
		want      string
	}{
		"missing volume": {"Completed", map[string]string{"wiki/data": "Completed 800"}, "git/repos is missing"},
		"too small": {
			"Completed", map[string]string{"wiki/data": "Completed 800", "git/repos": "Completed 199"},
			"git/repos has 199 of 200 bytes",
		},
		"all are named": {
			"PartiallyFailed", map[string]string{"wiki/data": "Failed"},
			"restore of current is PartiallyFailed with 0 errors; wiki/data is Failed; git/repos is missing",
		},
	} {
		t.Run(name, func(t *testing.T) {
			e := setup(t, nil, twoVolumes()...)
			e.Reconcile()
			e.velero(tc.phase, 4, tc.downloads)
			e.Reconcile()
			got := strings.Split(e.Want(restoretestv1alpha1.ReasonCheckFailed).Conditions[0].Message, "; ")
			for problem := range strings.SplitSeq(tc.want, "; ") {
				if !strings.Contains(strings.Join(got, "; "), problem) {
					t.Errorf("message = %q, want %q", got, problem)
				}
			}
			e.Reconcile()
			e.Reconcile()
			if e.restore() != nil {
				t.Error("the restore is still there")
			}
		})
	}
}

func TestForgottenVolumes(t *testing.T) {
	claim := func(name string, age time.Duration, change func(*corev1.PersistentVolumeClaim)) client.Object {
		claim := &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Namespace: "wiki", Name: name, CreationTimestamp: testenv.Ago(age)},
			Status:     corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
		}
		if change != nil {
			change(claim)
		}
		return claim
	}
	downloads := map[string]string{"wiki/data": "Completed 800", "git/repos": "Completed 200"}

	e := setup(t, nil, append(twoVolumes(),
		claim("data", 48*time.Hour, nil),
		claim("new", time.Minute, nil),
		claim("unused", 48*time.Hour, func(c *corev1.PersistentVolumeClaim) { c.Status.Phase = corev1.ClaimPending }),
		claim("cache", 48*time.Hour, func(c *corev1.PersistentVolumeClaim) {
			c.Labels = map[string]string{"velero.io/exclude-from-backup": "true"}
		}))...)
	e.Reconcile()
	e.velero("Completed", 4, downloads)
	e.Reconcile()
	status := e.Want(restoretestv1alpha1.ReasonPassed)
	if age := time.Since(status.BackupTime.Time).Round(time.Minute); age != 24*time.Hour {
		t.Errorf("the backup is %s old, want the time when Velero made it, a day ago", age)
	}

	e = setup(t, nil, append(twoVolumes(), claim("photos", 48*time.Hour, nil), claim("videos", 48*time.Hour, nil))...)
	e.Reconcile()
	e.velero("Completed", 4, downloads)
	e.Add(&corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Namespace: testenv.ScratchKey.Name + "-wiki", Name: "videos"},
	})
	e.Reconcile()
	got := e.Want(restoretestv1alpha1.ReasonCheckFailed).Conditions[0].Message
	if want := "wiki/videos is in the backup without its data; wiki/photos is not in the backup"; got != want {
		t.Errorf("message = %q, want %q", got, want)
	}
}

// setupChecks prepares a test with a check for each of the two volumes. Their pods get the given status.
func setupChecks(t *testing.T, statuses map[string]corev1.PodStatus) *env {
	t.Helper()
	e := setup(t, func(spec *restoretestv1alpha1.RestoreTestSpec) {
		spec.VolumeChecks = []restoretestv1alpha1.VolumeCheck{
			{Namespace: "wiki", Claim: "data", Image: "busybox:1", Command: []string{"test", "-s", "/data/wiki.db"}, RunAsUser: 1000},
			{Namespace: "git", Claim: "repos", Image: "git:2", Command: []string{"git", "fsck"}},
		}
	}, twoVolumes()...)
	e.Intercept.Create = func(
		ctx context.Context, c client.WithWatch, object client.Object, options ...client.CreateOption,
	) error {
		if pod, isPod := object.(*corev1.Pod); isPod {
			if !e.Exists(&networkingv1.NetworkPolicy{ObjectMeta: metav1.ObjectMeta{Namespace: pod.Namespace, Name: "no-network"}}) {
				t.Errorf("pod %s starts with an open network", pod.Name)
			}
			pod.Status = statuses[pod.Spec.Volumes[0].PersistentVolumeClaim.ClaimName]
			defer func() { pod.Status = corev1.PodStatus{Phase: corev1.PodPending} }() // what the API server answers
		}
		return c.Create(ctx, object, options...)
	}
	e.Intercept.Get = func(
		ctx context.Context, c client.WithWatch, key client.ObjectKey, object client.Object, options ...client.GetOption,
	) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return c.Get(ctx, key, object, options...)
	}
	e.Reconcile()
	e.ageRestore(5 * time.Minute)
	e.velero("Completed", 4, map[string]string{"wiki/data": "Completed 800", "git/repos": "Completed 200"})
	return e
}

func TestVolumeChecks(t *testing.T) {
	passed := corev1.PodStatus{Phase: corev1.PodSucceeded}
	container := func(phase corev1.PodPhase, state corev1.ContainerState) corev1.PodStatus {
		return corev1.PodStatus{Phase: phase, ContainerStatuses: []corev1.ContainerStatus{{State: state}}}
	}
	for name, tc := range map[string]struct {
		data   corev1.PodStatus
		reason string
		want   string
	}{
		"passed": {passed, restoretestv1alpha1.ReasonPassed, "2 volumes, 1000 bytes from current, 2 checks"},
		"failed": {
			container(corev1.PodFailed, corev1.ContainerState{
				Terminated: &corev1.ContainerStateTerminated{ExitCode: 1, Message: "database disk image is malformed\n"},
			}),
			restoretestv1alpha1.ReasonCheckFailed,
			"wiki/data: check ended with exit code 1: database disk image is malformed",
		},
		"no image": {
			container(corev1.PodPending, corev1.ContainerState{
				Waiting: &corev1.ContainerStateWaiting{Reason: "ErrImagePull", Message: "not found"},
			}),
			restoretestv1alpha1.ReasonCheckFailed, "wiki/data: check did not start: ErrImagePull not found",
		},
		"evicted": {
			corev1.PodStatus{Phase: corev1.PodFailed, Message: "The node was low on resource: memory."},
			restoretestv1alpha1.ReasonCheckFailed, "wiki/data: The node was low on resource: memory.",
		},
		"no node": {
			corev1.PodStatus{Phase: corev1.PodPending},
			restoretestv1alpha1.ReasonCheckFailed, "wiki/data: check did not end, the pod is Pending",
		},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) { // waits without taking time
				e := setupChecks(t, map[string]corev1.PodStatus{"data": tc.data, "repos": passed})
				e.Reconcile()
				if got := e.Want(tc.reason).Conditions[0].Message; got != tc.want {
					t.Errorf("message = %q, want %q", got, tc.want)
				}
			})
		})
	}
}

func TestSlowCheckIsWaitedFor(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := setupChecks(t, map[string]corev1.PodStatus{"data": {Phase: corev1.PodRunning}, "repos": {Phase: corev1.PodSucceeded}})
		start, get := time.Now(), e.Intercept.Get
		e.Intercept.Get = func(
			ctx context.Context, c client.WithWatch, key client.ObjectKey, object client.Object, options ...client.GetOption,
		) error {
			err := get(ctx, c, key, object, options...)
			if pod, isPod := object.(*corev1.Pod); isPod && time.Since(start) > time.Minute {
				pod.Status.Phase = corev1.PodSucceeded
			}
			return err
		}
		e.Reconcile()
		e.Want(restoretestv1alpha1.ReasonPassed)
	})
}

func TestIncompleteVolumeIsNotChecked(t *testing.T) {
	e := setupChecks(t, map[string]corev1.PodStatus{"data": {Phase: corev1.PodSucceeded}, "repos": {Phase: corev1.PodSucceeded}})
	download := testenv.Object(v2alpha1, "DataDownload", "download-data", nil)
	if !e.Exists(download) {
		t.Fatal("no download")
	}
	download.Object["status"] = map[string]any{"phase": "Completed", "progress": map[string]any{"bytesDone": int64(7)}}
	e.Save(download)
	e.Reconcile()
	if got := e.Want(restoretestv1alpha1.ReasonCheckFailed).Conditions[0].Message; got != "wiki/data has 7 of 800 bytes" {
		t.Errorf("message = %q", got)
	}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: testenv.ScratchKey.Name + "-wiki", Name: "check-0"}}
	if e.Exists(pod) {
		t.Error("looked into a volume that is not complete")
	}
}

func TestCheckPodHasNoRights(t *testing.T) {
	e := setupChecks(t, map[string]corev1.PodStatus{"data": {Phase: corev1.PodSucceeded}, "repos": {Phase: corev1.PodSucceeded}})
	e.Reconcile()
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: testenv.ScratchKey.Name + "-wiki", Name: "check-0"}}
	home := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: pod.Namespace}}
	if !e.Exists(pod) || !e.Exists(home) {
		t.Fatal("no check in the scratch namespace")
	}
	user, container := pod.Spec.SecurityContext, pod.Spec.Containers[0].SecurityContext
	if *user.RunAsUser != 1000 || !*user.RunAsNonRoot || *container.AllowPrivilegeEscalation || *pod.Spec.AutomountServiceAccountToken {
		t.Errorf("pod = %+v, want no rights", pod.Spec)
	}
	if got := home.Labels["pod-security.kubernetes.io/enforce"]; got != "baseline" {
		t.Errorf("pod security = %q, want baseline", got)
	}
}

func TestRejectedCheckIsAResult(t *testing.T) {
	e := setupChecks(t, nil)
	create := e.Intercept.Create
	e.Intercept.Create = func(
		ctx context.Context, c client.WithWatch, object client.Object, options ...client.CreateOption,
	) error {
		if _, isPod := object.(*corev1.Pod); isPod {
			return apierrors.NewForbidden(corev1.Resource("pods"), object.GetName(), errors.New("no latest tag"))
		}
		return create(ctx, c, object, options...)
	}
	e.Reconcile()
	if got := e.Want(restoretestv1alpha1.ReasonCheckFailed).Conditions[0].Message; !strings.Contains(got, "no latest tag") {
		t.Errorf("message = %q, want the reason", got)
	}
}

func TestInterruptedCheckGoesOn(t *testing.T) {
	e := setupChecks(t, map[string]corev1.PodStatus{"data": {Phase: corev1.PodSucceeded}, "repos": {Phase: corev1.PodSucceeded}})
	e.Intercept.Get = func(
		ctx context.Context, c client.WithWatch, key client.ObjectKey, object client.Object, options ...client.GetOption,
	) error {
		if _, isPod := object.(*corev1.Pod); isPod {
			return errors.New("connection lost")
		}
		return c.Get(ctx, key, object, options...)
	}
	if _, err := e.TryReconcile(); err == nil {
		t.Error("want an error, so that the check is retried")
	}
	e.Want(restoretestv1alpha1.ReasonRestoring)
	e.Intercept.Get = nil
	e.Reconcile() // the pods are already there
	e.Want(restoretestv1alpha1.ReasonPassed)
}

func TestTimeoutIsPassedOn(t *testing.T) {
	e := setup(t, func(spec *restoretestv1alpha1.RestoreTestSpec) {
		spec.Timeout = &metav1.Duration{Duration: 2 * time.Hour}
	}, twoVolumes()...)
	e.Reconcile()
	spec := e.restore().Object["spec"].(map[string]any)
	if got := spec["itemOperationTimeout"]; got != "2h0m0s" {
		t.Errorf("Velero stops after %v, want the timeout of the test", got)
	}
}

func TestObjects(t *testing.T) {
	everything := backup("objects", time.Hour, "Completed", map[string]any{}, "*")
	drova := func(spec *restoretestv1alpha1.RestoreTestSpec) { spec.Namespaces = []string{"drova"} }

	e := setup(t, drova, everything, namespace("drova", ""))
	e.Reconcile()
	spec := e.restore().Object["spec"].(map[string]any)
	if got := spec["includedResources"].([]any); len(got) != 2 || got[0] != "secrets" || got[1] != "configmaps" || spec["restorePVs"] != false {
		t.Errorf("spec = %v, want only secrets and config maps", spec)
	}
	want := map[string]any{"matchExpressions": []any{map[string]any{"key": "bucket-provisioner", "operator": "DoesNotExist"}}}
	if !reflect.DeepEqual(spec["labelSelector"], want) {
		t.Errorf("selector = %v, want to leave out the claims of real buckets", spec["labelSelector"])
	}
	e.velero("Completed", 37, nil)
	e.Reconcile()
	if got := e.Want(restoretestv1alpha1.ReasonPassed).Conditions[0].Message; got != "37 secrets and config maps from objects" {
		t.Errorf("message = %q", got)
	}

	e = setup(t, drova, everything, namespace("drova", ""))
	e.Reconcile()
	e.velero("Completed", 1, nil) // kube-root-ca.crt
	e.Reconcile()
	e.Want(restoretestv1alpha1.ReasonCheckFailed)
}

func TestNotRestorable(t *testing.T) {
	only := func(names ...string) func(*restoretestv1alpha1.RestoreTestSpec) {
		return func(spec *restoretestv1alpha1.RestoreTestSpec) { spec.Namespaces = names }
	}
	files := fixture(v1, "PodVolumeBackup", "files", map[string]string{"velero.io/backup-uid": "uid-current"}, nil, nil)
	everything := backup("objects", time.Minute, "Completed", map[string]any{}, "*")
	snapshots := map[string]any{"csiVolumeSnapshotsAttempted": int64(1)}
	empty := backup("empty", time.Hour, "Completed", map[string]any{}, "wiki").(*unstructured.Unstructured)
	empty.Object["spec"].(map[string]any)["snapshotMoveData"] = true

	for name, tc := range map[string]struct {
		change  func(*restoretestv1alpha1.RestoreTestSpec)
		objects []client.Object
		want    string
	}{
		"check of unknown volume": {
			func(spec *restoretestv1alpha1.RestoreTestSpec) {
				spec.VolumeChecks = []restoretestv1alpha1.VolumeCheck{{Namespace: "wiki", Claim: "typo"}}
			}, twoVolumes(), "there is a check for wiki/typo, but no such volume in backup current",
		},
		"unknown schedule": {
			func(spec *restoretestv1alpha1.RestoreTestSpec) { spec.VeleroSchedule = "typo" }, nil, "schedule typo not found",
		},
		"no complete backup": {
			nil, []client.Object{backup("b", time.Hour, "Failed", map[string]any{}, "wiki")}, "no complete backup",
		},
		"whole cluster":        {nil, []client.Object{everything}, "set namespaces"},
		"unknown namespace":    {only("typo"), []client.Object{everything}, "namespace typo not found"},
		"namespace not saved":  {only("mail"), twoVolumes(), "namespace mail is not in backup current"},
		"name too long":        {only(strings.Repeat("x", 60)), []client.Object{everything}, "too long"},
		"file system backup":   {nil, append(twoVolumes(), files), "file system backups"},
		"snapshots, not moved": {nil, []client.Object{backup("b", time.Hour, "Completed", snapshots, "wiki")}, "data mover"},
		"volumes not saved":    {nil, []client.Object{empty}, "backup empty holds no volume of namespace wiki"},
		"one namespace missing": {
			nil, twoVolumes()[:5], "backup current holds no volume of namespace git",
		},
		"only the others saved": {
			only("git"), twoVolumes()[:5], "backup current holds no volume of namespace git",
		},
		"foreign namespace": {nil, append(twoVolumes(), namespace("nightly-restore-wiki", "somebody")), "does not belong to this test"},
	} {
		t.Run(name, func(t *testing.T) {
			e := setup(t, tc.change, tc.objects...)
			e.Reconcile()
			if got := e.Want(restoretestv1alpha1.ReasonNotRestorable).Conditions[0].Message; !strings.Contains(got, tc.want) {
				t.Errorf("message = %q, want %q", got, tc.want)
			}
			if e.restore() != nil || e.Exists(namespace("nightly-restore-git", "")) {
				t.Error("started a restore that cannot work")
			}
		})
	}
}

func TestForeignNamespaceIsNeverDeleted(t *testing.T) {
	foreign, renamed := namespace("nightly-restore-wiki", "somebody"), namespace("production", testenv.UID)
	e := setup(t, nil, append(twoVolumes(), foreign, renamed)...)
	e.Reconcile()
	e.Reconcile()
	test := testenv.Test(restoretestv1alpha1.RestoreTestSpec{})
	if _, err := (velero.Engine{Client: e}).Remove(t.Context(), test); err != nil {
		t.Fatal(err)
	}
	if !e.Exists(foreign) || !e.Exists(renamed) {
		t.Error("deleted a namespace that is not a scratch namespace of this test")
	}
}

func TestClaimWithoutData(t *testing.T) {
	e := setup(t, nil, twoVolumes()...)
	e.Reconcile()
	for _, name := range []string{"data", "forgotten"} {
		e.Add(&corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Namespace: "nightly-restore-wiki", Name: name},
		})
	}
	e.velero("Completed", 4, map[string]string{"wiki/data": "Completed 800", "git/repos": "Completed 200"})
	e.Reconcile()
	if got := e.Want(restoretestv1alpha1.ReasonCheckFailed).Conditions[0].Message; got != "wiki/forgotten is in the backup without its data" {
		t.Errorf("message = %q", got)
	}
}

// An old volume can only be there because somebody bound it on purpose. Its data was never ours.
func TestOldVolumeIsNeverDeleted(t *testing.T) {
	scratch := namespace("nightly-restore-wiki", "test-uid")
	scratch.CreationTimestamp = metav1.Now()
	old, restored := retained("old", scratch.Name, "forgotten"), retained("restored", scratch.Name, "data")
	old.CreationTimestamp = metav1.NewTime(time.Now().Add(-time.Hour))
	restored.CreationTimestamp = metav1.NewTime(time.Now().Add(time.Second))
	e := setup(t, nil, append(twoVolumes(), scratch, old, restored)...)
	test := testenv.Test(restoretestv1alpha1.RestoreTestSpec{})
	if gone, err := (velero.Engine{Client: e}).Remove(t.Context(), test); gone || err != nil {
		t.Fatalf("remove = %v, %v, want to wait", gone, err)
	}
	if !e.Exists(old) || old.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimRetain {
		t.Error("the old volume would be deleted")
	}
	if !e.Exists(restored) || restored.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimDelete {
		t.Error("the restored volume would stay")
	}
}

func TestRejectedRestoreLeavesNothing(t *testing.T) {
	e := setup(t, nil, twoVolumes()...)
	e.Intercept.Create = func(ctx context.Context, c client.WithWatch, object client.Object, options ...client.CreateOption) error {
		if object.GetObjectKind().GroupVersionKind().Kind == "Restore" {
			return apierrors.NewBadRequest("no")
		}
		return c.Create(ctx, object, options...)
	}
	e.Reconcile()
	e.Want(restoretestv1alpha1.ReasonNotRestorable)
	for range 3 {
		e.Reconcile()
	}
	if e.Exists(namespace("nightly-restore-wiki", "")) || len(e.Current().Finalizers) != 0 {
		t.Error("the namespaces are still there")
	}
}

// stop checks that a running restore is cancelled and that nothing is deleted under Velero's feet.
func (e *env) stop() {
	e.T.Helper()
	e.Reconcile()
	download := testenv.Object(v2alpha1, "DataDownload", "download-data", nil)
	if !e.Exists(download) {
		e.T.Fatal("no download")
	}
	if cancelled, _, _ := unstructured.NestedBool(download.Object, "spec", "cancel"); !cancelled {
		e.T.Error("the data mover still runs")
	}
	if !e.Exists(namespace("nightly-restore-wiki", "")) || e.restore() == nil {
		e.T.Error("cleaned up while Velero was still writing")
	}
}

func TestDeletedWhileRestoring(t *testing.T) {
	half := retained("half", testenv.TestKey.Namespace, "download-data") // the data mover had not handed it over
	e := setup(t, nil, append(twoVolumes(), half)...)
	e.Reconcile()
	e.velero("WaitingForPluginOperations", 4, map[string]string{"wiki/data": "InProgress"})
	test := &restoretestv1alpha1.RestoreTest{ObjectMeta: metav1.ObjectMeta{Namespace: testenv.TestKey.Namespace, Name: testenv.TestKey.Name}}
	e.Drop(test)
	e.stop()

	e.velero("PartiallyFailed", 4, nil)
	e.Reconcile()
	if !e.Exists(half) || half.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimDelete {
		t.Error("the half restored volume would stay")
	}
	e.Drop(half)
	for range 3 {
		e.Reconcile()
	}
	if e.restore() != nil || e.Exists(namespace("nightly-restore-wiki", "")) || e.Exists(test) {
		t.Error("something is left of the deleted test")
	}
}

func TestTimeoutWhileRestoring(t *testing.T) {
	e := setup(t, nil, twoVolumes()...)
	e.Reconcile()
	e.velero("InProgress", 0, map[string]string{"wiki/data": "InProgress"})
	e.ageRestore(late)
	e.Reconcile()
	if got := e.Want(restoretestv1alpha1.ReasonTimeout).Conditions[0].Message; !strings.Contains(got, "InProgress") {
		t.Errorf("message = %q", got)
	}
	e.stop()
	e.velero("PartiallyFailed", 4, nil)
	for range 3 {
		e.Reconcile()
	}
	if e.restore() != nil || e.Exists(namespace("nightly-restore-wiki", "")) {
		t.Error("something is left after the timeout")
	}
}

func TestInterruptedStartGoesOn(t *testing.T) {
	e := setup(t, nil, append(twoVolumes(), namespace("nightly-restore-wiki", "test-uid"))...)
	e.Reconcile()
	if e.restore() == nil || !e.Exists(namespace("nightly-restore-git", "")) {
		t.Error("the restore did not start")
	}
}
