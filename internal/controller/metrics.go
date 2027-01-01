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
	"github.com/prometheus/client_golang/prometheus"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/metrics"

	restoretestv1alpha1 "github.com/Tim275/restoretest-operator/api/v1alpha1"
)

var (
	labels = []string{"namespace", "name"}

	passed = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "restoretest_passed",
		Help: "1 if the last finished test passed, 0 if it failed.",
	}, labels)
	lastSuccess = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "restoretest_last_success_timestamp_seconds",
		Help: "Unix time of the last passed test, 0 if there was none.",
	}, labels)
)

func init() {
	metrics.Registry.MustRegister(passed, lastSuccess)
}

// export sets the metrics from the status, so they survive a restart. Only scheduled tests have metrics.
func export(test *restoretestv1alpha1.RestoreTest) {
	if test.Spec.Schedule == "" {
		forget(types.NamespacedName{Namespace: test.Namespace, Name: test.Name})
		return
	}
	success := 0.0
	if test.Status.LastSuccessTime != nil {
		success = float64(test.Status.LastSuccessTime.Unix())
	}
	lastSuccess.WithLabelValues(test.Namespace, test.Name).Set(success)

	verified := meta.FindStatusCondition(test.Status.Conditions, restoretestv1alpha1.ConditionVerified)
	if verified == nil || verified.Status == metav1.ConditionUnknown {
		return // still running, keep the last result
	}
	result := 0.0
	if verified.Status == metav1.ConditionTrue {
		result = 1
	}
	passed.WithLabelValues(test.Namespace, test.Name).Set(result)
}

func forget(test types.NamespacedName) {
	passed.DeleteLabelValues(test.Namespace, test.Name)
	lastSuccess.DeleteLabelValues(test.Namespace, test.Name)
}
