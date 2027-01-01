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
	"errors"
	"fmt"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	"sigs.k8s.io/controller-runtime/pkg/client"

	restoretestv1alpha1 "github.com/Tim275/restoretest-operator/api/v1alpha1"
	"github.com/Tim275/restoretest-operator/internal/restore"
)

// runChecks runs the volume checks of the test side by side and returns the problems they found.
// The pods stay until their namespace is deleted, so a restarted operator finds them again.
func (e Engine) runChecks(ctx context.Context, test *restoretestv1alpha1.RestoreTest) ([]string, error) {
	pods := make([]*corev1.Pod, len(test.Spec.VolumeChecks))
	for i, check := range test.Spec.VolumeChecks {
		pods[i] = checkPod(check)
		pods[i].Namespace = scratchNamespace(test, check.Namespace)
		pods[i].Name = fmt.Sprintf("check-%d", i)
		err := e.startIsolated(ctx, pods[i])
		if restore.Rejected(err) {
			pods[i].Status = corev1.PodStatus{Phase: corev1.PodFailed, Message: err.Error()}
		} else if err != nil {
			return nil, err
		}
	}
	if err := e.waitFor(ctx, pods); err != nil {
		return nil, err
	}
	var problems []string
	for i, check := range test.Spec.VolumeChecks {
		if pods[i].Status.Phase != corev1.PodSucceeded {
			problems = append(problems, check.Namespace+"/"+check.Claim+": "+outcome(pods[i]))
		}
	}
	return problems, nil
}

// startIsolated closes the network of the namespace before it creates the pod.
func (e Engine) startIsolated(ctx context.Context, pod *corev1.Pod) error {
	noNetwork := &networkingv1.NetworkPolicy{
		ObjectMeta: metav1.ObjectMeta{Namespace: pod.Namespace, Name: "no-network"},
		Spec: networkingv1.NetworkPolicySpec{
			PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeIngress, networkingv1.PolicyTypeEgress},
		},
	}
	for _, object := range []client.Object{noNetwork, pod} {
		if err := e.Client.Create(ctx, object); err != nil && !apierrors.IsAlreadyExists(err) {
			return err
		}
	}
	return nil
}

// waitFor returns when all pods have ended or the time for the checks is over.
func (e Engine) waitFor(ctx context.Context, pods []*corev1.Pod) error {
	err := wait.PollUntilContextCancel(ctx, 2*time.Second, true, func(ctx context.Context) (bool, error) {
		running := false
		for _, pod := range pods {
			if ended(pod) {
				continue
			}
			if err := e.Client.Get(ctx, client.ObjectKeyFromObject(pod), pod); err != nil {
				return false, err
			}
			running = running || !ended(pod)
		}
		return !running, nil
	})
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return nil
	}
	return err
}

func ended(pod *corev1.Pod) bool {
	return pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed
}

// outcome says why a check has not passed.
func outcome(pod *corev1.Pod) string {
	if pod.Status.Message != "" { // rejected or evicted
		return pod.Status.Message
	}
	for _, container := range pod.Status.ContainerStatuses {
		if end := container.State.Terminated; end != nil {
			return fmt.Sprintf("check ended with exit code %d: %s", end.ExitCode, strings.TrimSpace(end.Message))
		}
		if waiting := container.State.Waiting; waiting != nil {
			return fmt.Sprintf("check did not start: %s %s", waiting.Reason, waiting.Message)
		}
	}
	return fmt.Sprintf("check did not end, the pod is %s", pod.Status.Phase)
}

func checkPod(check restoretestv1alpha1.VolumeCheck) *corev1.Pod {
	return &corev1.Pod{Spec: corev1.PodSpec{
		RestartPolicy:                corev1.RestartPolicyNever,
		AutomountServiceAccountToken: new(false),
		SecurityContext: &corev1.PodSecurityContext{
			RunAsUser:      &check.RunAsUser,
			RunAsNonRoot:   new(check.RunAsUser != 0),
			SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
		},
		Volumes: []corev1.Volume{{Name: "data", VolumeSource: corev1.VolumeSource{
			PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: check.Claim},
		}}},
		Containers: []corev1.Container{{
			Name:         "check",
			Image:        check.Image,
			Command:      check.Command,
			VolumeMounts: []corev1.VolumeMount{{Name: "data", MountPath: "/data"}},
			Resources: corev1.ResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("10m"),
					corev1.ResourceMemory: resource.MustParse("64Mi"),
				},
				Limits: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("512Mi")},
			},
			SecurityContext: &corev1.SecurityContext{
				AllowPrivilegeEscalation: new(false),
				Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
			},
			// the end of the output becomes the message
			TerminationMessagePolicy: corev1.TerminationMessageFallbackToLogsOnError,
		}},
	}}
}
