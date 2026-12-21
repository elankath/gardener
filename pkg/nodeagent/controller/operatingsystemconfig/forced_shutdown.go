// SPDX-FileCopyrightText: Contributors to the Gardener project
//
// SPDX-License-Identifier: Apache-2.0

package operatingsystemconfig

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	machinev1alpha1 "github.com/gardener/machine-controller-manager/pkg/apis/machine/v1alpha1"
	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	internalapi "k8s.io/cri-api/pkg/apis"
	criclient "k8s.io/cri-client/pkg"

	v1beta1constants "github.com/gardener/gardener/pkg/apis/core/v1beta1/constants"
)

const containerdSocket = "unix:///run/containerd/containerd.sock"

// stopKubeletAndPodsBeforeUpdate stops the kubelet via D-Bus, bulk-terminates all pod sandboxes
// via the CRI API, waits the grace period, then force-removes any survivors.
// The caller is expected to run the OS update script immediately after this returns.
func (r *Reconciler) stopKubeletAndPodsBeforeUpdate(ctx context.Context, log logr.Logger, node *corev1.Node, gracePeriod time.Duration) error {
	log.Info("RadicalInPlaceUpdatePOC: stopKubeletAndPodsBeforeUpdate commencin")

	log.Info("RadicalInPlaceUpdatePOC: stopping kubelet service via D-Bus")
	if err := r.DBus.Stop(ctx, r.Recorder, node, v1beta1constants.OperatingSystemConfigUnitNameKubeletService); err != nil {
		log.Error(err, "RadicalInPlaceUpdatePOC: failed to stop kubelet service")
		return fmt.Errorf("stopping kubelet: %w", err)
	}
	log.Info("RadicalInPlaceUpdatePOC: kubelet service stop requested via D-Bus")

	log.Info("RadicalInPlaceUpdatePOC: connecting to CRI runtime", "socket", containerdSocket)
	runtimeSvc, err := criclient.NewRemoteRuntimeService(ctx, containerdSocket, 10*time.Second, nil, false)
	if err != nil {
		log.Error(err, "RadicalInPlaceUpdatePOC: failed to connect to CRI runtime", "socket", containerdSocket)
		return fmt.Errorf("connecting to CRI at %s: %w", containerdSocket, err)
	}
	defer runtimeSvc.Close(ctx)
	log.Info("RadicalInPlaceUpdatePOC: connected to CRI runtime")

	log.Info("RadicalInPlaceUpdatePOC: listing pod sandboxes")
	sandboxIDs, err := listSandboxIDs(ctx, runtimeSvc)
	if err != nil {
		log.Error(err, "RadicalInPlaceUpdatePOC: failed to list pod sandboxes")
		return fmt.Errorf("listing pod sandboxes: %w", err)
	}
	log.Info("RadicalInPlaceUpdatePOC: terminating pod sandboxes", "count", len(sandboxIDs))

	if stopErr := stopSandboxes(ctx, runtimeSvc, sandboxIDs); stopErr != nil {
		log.Error(stopErr, "RadicalInPlaceUpdatePOC: errors stopping pod sandboxes (continuing)")
	} else {
		log.Info("RadicalInPlaceUpdatePOC: all sandboxes stopped cleanly")
	}

	log.Info("RadicalInPlaceUpdatePOC: waiting grace period", "gracePeriod", gracePeriod)
	select {
	case <-time.After(gracePeriod):
	case <-ctx.Done():
		return ctx.Err()
	}
	log.Info("RadicalInPlaceUpdatePOC: grace period expired", "gracePeriod", gracePeriod)

	if killErr := killRemainingSandboxes(ctx, log, runtimeSvc); killErr != nil {
		log.Error(killErr, "RadicalInPlaceUpdatePOC: errors force-removing surviving sandboxes (continuing)")
	} else {
		log.Info("RadicalInPlaceUpdatePOC: no surviving sandboxes after grace period")
	}

	log.Info("RadicalInPlaceUpdatePOC: stopKubeletAndPodsBeforeUpdate complete")
	return nil
}

func listSandboxIDs(ctx context.Context, runtimeSvc internalapi.RuntimeService) ([]string, error) {
	resp, err := runtimeSvc.ListPodSandbox(ctx, nil)
	if err != nil {
		return nil, err
	}
	ids := make([]string, 0, len(resp))
	for _, s := range resp {
		ids = append(ids, s.GetId())
	}
	return ids, nil
}

func stopSandboxes(ctx context.Context, runtimeSvc internalapi.RuntimeService, ids []string) error {
	var errs []string
	for _, id := range ids {
		if err := runtimeSvc.StopPodSandbox(ctx, id); err != nil {
			errs = append(errs, fmt.Sprintf("sandbox %s: %v", id, err))
		}
	}
	if len(errs) > 0 {
		return errors.New(strings.Join(errs, ", "))
	}
	return nil
}

// newReadyForUpdateCondition returns a NodeInPlaceUpdate condition set to ReadyForUpdate with the given timestamp.
func newReadyForUpdateCondition(now metav1.Time) corev1.NodeCondition {
	return corev1.NodeCondition{
		Type:               machinev1alpha1.NodeInPlaceUpdate,
		Status:             corev1.ConditionTrue,
		Reason:             machinev1alpha1.ReadyForUpdate,
		Message:            "RadicalInPlaceUpdatePOC: stopKubeletAndPodsBeforeUpdate done, node ready for in-place update",
		LastTransitionTime: now,
	}
}

// setReadyForUpdateCondition upserts the NodeInPlaceUpdate condition on node to ReadyForUpdate.
func setReadyForUpdateCondition(node *corev1.Node, now metav1.Time) {
	cond := newReadyForUpdateCondition(now)
	for i, c := range node.Status.Conditions {
		if c.Type == machinev1alpha1.NodeInPlaceUpdate {
			node.Status.Conditions[i] = cond
			return
		}
	}
	node.Status.Conditions = append(node.Status.Conditions, cond)
}

func killRemainingSandboxes(ctx context.Context, log logr.Logger, runtimeSvc internalapi.RuntimeService) error {
	resp, err := runtimeSvc.ListPodSandbox(ctx, nil)
	if err != nil {
		return fmt.Errorf("re-listing sandboxes after grace period: %w", err)
	}

	var errs []string
	for _, s := range resp {
		log.Info("RadicalInPlaceUpdatePOC: force-removing surviving pod sandbox", "id", s.GetId())
		if err := runtimeSvc.RemovePodSandbox(ctx, s.GetId()); err != nil {
			errs = append(errs, fmt.Sprintf("sandbox %s: %v", s.GetId(), err))
		}
	}
	if len(errs) > 0 {
		return errors.New(strings.Join(errs, ", "))
	}
	return nil
}
