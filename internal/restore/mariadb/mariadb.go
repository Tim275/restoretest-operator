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

// Package mariadb restores a PhysicalBackup of the mariadb-operator.
package mariadb

import (
	"context"
	"slices"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	restoretestv1alpha1 "github.com/Tim275/restoretest-operator/api/v1alpha1"
	"github.com/Tim275/restoretest-operator/internal/kube"
	"github.com/Tim275/restoretest-operator/internal/restore"
)

const apiVersion = "k8s.mariadb.com/v1alpha1"

// Engine implements restore.Engine.
type Engine struct {
	Client client.Client
	Exec   kube.Exec
	// OperatorNamespace is where the mariadb-operator runs.
	OperatorNamespace string
}

func newObject(kind string) *unstructured.Unstructured {
	object := &unstructured.Unstructured{}
	object.SetAPIVersion(apiVersion)
	object.SetKind(kind)
	return object
}

// text returns a string of an object, or "" if it is not set.
func text(object map[string]any, path ...string) string {
	value, _, _ := unstructured.NestedString(object, path...)
	return value
}

func firstSet(values ...string) string {
	for _, value := range values {
		if value != "" {
			return value
		}
	}
	return ""
}

func (e Engine) Empty() client.Object { return newObject("MariaDB") }

// spec returns the spec of an object in the namespace of the test.
func (e Engine) spec(
	ctx context.Context, test *restoretestv1alpha1.RestoreTest, kind, name string,
) (map[string]any, error) {
	object := newObject(kind)
	err := e.Client.Get(ctx, client.ObjectKey{Namespace: test.Namespace, Name: name}, object)
	if apierrors.IsNotFound(err) {
		return nil, restore.NotRestorable(kind + " " + name + " not found")
	}
	if err != nil {
		return nil, err
	}
	spec, _, err := unstructured.NestedMap(object.Object, "spec")
	return spec, err
}

// Build describes a single server without Galera, replication and metrics that starts from the backup.
func (e Engine) Build(ctx context.Context, test *restoretestv1alpha1.RestoreTest) (client.Object, error) {
	backup, err := e.spec(ctx, test, "PhysicalBackup", test.Spec.PhysicalBackup)
	if err != nil {
		return nil, err
	}
	source, err := e.spec(ctx, test, "MariaDB", text(backup, "mariaDbRef", "name"))
	if err != nil {
		return nil, err
	}
	class, err := kube.StorageClass(ctx, e.Client, test, firstSet(
		text(source, "storage", "storageClassName"),
		text(source, "storage", "volumeClaimTemplate", "storageClassName"),
	))
	if err != nil {
		return nil, err
	}

	spec := map[string]any{
		"bootstrapFrom": bootstrapFrom(test, backup),
		"storage": map[string]any{
			"size": firstSet(
				text(source, "storage", "size"),
				text(source, "storage", "volumeClaimTemplate", "resources", "requests", "storage"),
			),
			"storageClassName":   class,
			"pvcRetentionPolicy": map[string]any{"whenDeleted": "Delete", "whenScaled": "Delete"},
		},
	}
	fields := []string{
		"image", "imagePullSecrets", "rootPasswordSecretKeyRef", "rootEmptyPassword",
		"resources", "podSecurityContext", "securityContext",
	}
	// the operator itself adds myCnfConfigMapKeyRef when myCnf is set
	if text(source, "myCnf") != "" {
		fields = append(fields, "myCnf")
	} else {
		fields = append(fields, "myCnfConfigMapKeyRef")
	}
	for _, field := range fields {
		if value, found := source[field]; found {
			spec[field] = value
		}
	}

	scratch := newObject("MariaDB")
	scratch.Object["spec"] = spec
	return scratch, nil
}

func bootstrapFrom(test *restoretestv1alpha1.RestoreTest, backup map[string]any) map[string]any {
	bootstrap := map[string]any{
		"backupRef": map[string]any{"kind": "PhysicalBackup", "name": test.Spec.PhysicalBackup},
	}
	if resources, found := backup["resources"]; found {
		bootstrap["restoreJob"] = map[string]any{"resources": resources}
	}
	return bootstrap
}

func (e Engine) Prepare(ctx context.Context, test *restoretestv1alpha1.RestoreTest, scratch client.Object) error {
	if err := controllerutil.SetControllerReference(test, scratch, e.Client.Scheme()); err != nil {
		return err
	}
	pods := map[string]string{"app.kubernetes.io/name": "mariadb", "app.kubernetes.io/instance": scratch.GetName()}
	return kube.CloseNetwork(ctx, e.Client, test, pods, kube.FromNamespace(e.OperatorNamespace))
}

func (e Engine) Ready(scratch client.Object) (time.Time, string) {
	ready, err := readyCondition(scratch.(*unstructured.Unstructured))
	switch {
	case err != nil:
		return time.Time{}, err.Error()
	case ready == nil:
		return time.Time{}, "no status yet"
	case ready.Status != metav1.ConditionTrue:
		return time.Time{}, ready.Message
	}
	return ready.LastTransitionTime.Time, ""
}

func readyCondition(object *unstructured.Unstructured) (*metav1.Condition, error) {
	var typed struct {
		Status struct {
			Conditions []metav1.Condition `json:"conditions"`
		} `json:"status"`
	}
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(object.Object, &typed); err != nil {
		return nil, err
	}
	return meta.FindStatusCondition(typed.Status.Conditions, "Ready"), nil
}

func (e Engine) Inspect(
	ctx context.Context, test *restoretestv1alpha1.RestoreTest, scratch client.Object,
) (restore.Result, error) {
	expected, err := e.expected(ctx, test, scratch.GetCreationTimestamp().Time)
	if err != nil {
		return restore.Result{}, err
	}
	restored := server{exec: e.Exec, namespace: scratch.GetNamespace(), pod: scratch.GetName() + "-0"}
	return restore.CheckDatabases(ctx, restored, test, expected)
}

// expected returns the databases that the operator manages in the source and that are old enough for the backup.
func (e Engine) expected(
	ctx context.Context, test *restoretestv1alpha1.RestoreTest, started time.Time,
) ([]string, error) {
	backup, err := e.spec(ctx, test, "PhysicalBackup", test.Spec.PhysicalBackup)
	if err != nil {
		return nil, err
	}
	var databases unstructured.UnstructuredList
	databases.SetAPIVersion(apiVersion)
	databases.SetKind("DatabaseList")
	if err := e.Client.List(ctx, &databases, client.InNamespace(test.Namespace)); err != nil {
		return nil, err
	}

	var names []string
	for _, database := range databases.Items {
		ready, err := readyCondition(&database)
		if err != nil {
			return nil, err
		}
		ofSource := text(database.Object, "spec", "mariaDbRef", "name") == text(backup, "mariaDbRef", "name")
		exists := ready != nil && ready.Status == metav1.ConditionTrue
		age := started.Sub(database.GetCreationTimestamp().Time)
		if ofSource && exists && age > restore.NewDatabase {
			names = append(names, firstSet(text(database.Object, "spec", "name"), database.GetName()))
		}
	}
	slices.Sort(names)
	return slices.Compact(names), nil
}

func (e Engine) Remove(ctx context.Context, test *restoretestv1alpha1.RestoreTest) (bool, error) {
	return kube.RemoveScratch(ctx, e.Client, test, e.Empty())
}
