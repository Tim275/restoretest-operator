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

// Package testenv runs the controller in tests against a fake cluster.
package testenv

import (
	"errors"
	"testing"
	"time"

	cnpgv1 "github.com/cloudnative-pg/api/pkg/api/v1"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	restoretestv1alpha1 "github.com/Tim275/restoretest-operator/api/v1alpha1"
	"github.com/Tim275/restoretest-operator/internal/controller"
	"github.com/Tim275/restoretest-operator/internal/restore"
)

const (
	Namespace = "databases"
	Name      = "nightly"
	UID       = "test-uid"
)

var (
	TestKey    = client.ObjectKey{Namespace: Namespace, Name: Name}
	ScratchKey = client.ObjectKey{Namespace: Namespace, Name: Name + "-restore"}
)

// Env is a fake cluster with one RestoreTest and the storage classes "delete" and "retain".
type Env struct {
	client.WithWatch
	T       *testing.T
	engines func(client.Client) restore.Engines
	// Intercept makes calls of the operator fail, but not those of the test.
	Intercept interceptor.Funcs
}

// New creates the cluster. The engines get the client of the operator.
func New(
	t *testing.T, engines func(client.Client) restore.Engines,
	spec restoretestv1alpha1.RestoreTestSpec, objects ...client.Object,
) *Env {
	t.Helper()
	scheme := runtime.NewScheme()
	err := errors.Join(
		clientgoscheme.AddToScheme(scheme), cnpgv1.AddToScheme(scheme), restoretestv1alpha1.AddToScheme(scheme))
	if err != nil {
		t.Fatal(err)
	}
	objects = append(objects, Test(spec),
		storageClass("delete", corev1.PersistentVolumeReclaimDelete),
		storageClass("retain", corev1.PersistentVolumeReclaimRetain))
	cluster := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&restoretestv1alpha1.RestoreTest{}).WithObjects(objects...).Build()
	return &Env{WithWatch: cluster, T: t, engines: engines}
}

// Test returns the RestoreTest of the environment.
func Test(spec restoretestv1alpha1.RestoreTestSpec) *restoretestv1alpha1.RestoreTest {
	return &restoretestv1alpha1.RestoreTest{
		ObjectMeta: metav1.ObjectMeta{Namespace: Namespace, Name: Name, UID: UID},
		Spec:       spec,
	}
}

func storageClass(name string, policy corev1.PersistentVolumeReclaimPolicy) *storagev1.StorageClass {
	return &storagev1.StorageClass{ObjectMeta: metav1.ObjectMeta{Name: name}, ReclaimPolicy: &policy}
}

// Object returns an object of a kind that has no Go type here.
func Object(apiVersion, kind, name string, spec map[string]any) *unstructured.Unstructured {
	object := &unstructured.Unstructured{Object: map[string]any{}}
	object.SetAPIVersion(apiVersion)
	object.SetKind(kind)
	object.SetNamespace(Namespace)
	object.SetName(name)
	if spec != nil {
		object.Object["spec"] = spec
	}
	return object
}

// TryReconcile runs the controller once.
func (e *Env) TryReconcile() (ctrl.Result, error) {
	operator := interceptor.NewClient(e.WithWatch, e.Intercept)
	reconciler := &controller.RestoreTestReconciler{Client: operator, Engines: e.engines(operator)}
	return reconciler.Reconcile(e.T.Context(), ctrl.Request{NamespacedName: TestKey})
}

// Reconcile runs the controller once, without an error.
func (e *Env) Reconcile() ctrl.Result {
	e.T.Helper()
	result, err := e.TryReconcile()
	if err != nil {
		e.T.Fatal(err)
	}
	return result
}

// Want checks the result of the test and returns its status.
func (e *Env) Want(reason string) restoretestv1alpha1.RestoreTestStatus {
	e.T.Helper()
	status := e.Current().Status
	if len(status.Conditions) != 1 || status.Conditions[0].Reason != reason {
		e.T.Fatalf("conditions = %+v, want reason %s", status.Conditions, reason)
	}
	return status
}

// Current returns the RestoreTest as it is stored.
func (e *Env) Current() *restoretestv1alpha1.RestoreTest {
	e.T.Helper()
	var test restoretestv1alpha1.RestoreTest
	if err := e.Get(e.T.Context(), TestKey, &test); err != nil {
		e.T.Fatal(err)
	}
	return &test
}

// Change changes the RestoreTest, its status too.
func (e *Env) Change(change func(*restoretestv1alpha1.RestoreTest)) {
	e.T.Helper()
	test := e.Current()
	change(test)
	status := test.Status
	e.Save(test)
	test.Status = status // Update returns the stored status
	if err := e.Status().Update(e.T.Context(), test); err != nil {
		e.T.Fatal(err)
	}
}

// Scratch reads the scratch copy into the object and returns false if there is none.
func (e *Env) Scratch(object client.Object) bool {
	e.T.Helper()
	object.SetNamespace(ScratchKey.Namespace)
	object.SetName(ScratchKey.Name)
	return e.Exists(object)
}

// Exists reads the object and returns false if it is gone.
func (e *Env) Exists(object client.Object) bool {
	e.T.Helper()
	err := e.Get(e.T.Context(), client.ObjectKeyFromObject(object), object)
	if client.IgnoreNotFound(err) != nil {
		e.T.Fatal(err)
	}
	return err == nil
}

// Save stores a changed object.
func (e *Env) Save(object client.Object) {
	e.T.Helper()
	if err := e.Update(e.T.Context(), object); err != nil {
		e.T.Fatal(err)
	}
}

// Add creates an object.
func (e *Env) Add(object client.Object) {
	e.T.Helper()
	if err := e.Create(e.T.Context(), object); err != nil {
		e.T.Fatal(err)
	}
}

// Drop deletes an object.
func (e *Env) Drop(object client.Object) {
	e.T.Helper()
	if err := e.Delete(e.T.Context(), object); err != nil {
		e.T.Fatal(err)
	}
}

// Ago returns the time that long ago.
func Ago(age time.Duration) metav1.Time { return metav1.NewTime(time.Now().Add(-age)) }
