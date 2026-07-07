// Copyright 2026 Redpanda Data, Inc.
//
// Use of this software is governed by the Business Source License
// included in the file licenses/BSL.md
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0

package redpanda

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/go-logr/logr"
	"github.com/redpanda-data/common-go/otelutil/log"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/cluster"
	ctrlcontroller "sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	mcbuilder "sigs.k8s.io/multicluster-runtime/pkg/builder"
	mcreconcile "sigs.k8s.io/multicluster-runtime/pkg/reconcile"

	redpandav1alpha2 "github.com/redpanda-data/redpanda-operator/operator/api/redpanda/v1alpha2"
	"github.com/redpanda-data/redpanda-operator/operator/internal/controller"
	"github.com/redpanda-data/redpanda-operator/operator/internal/controller/pvcunbinder"
	"github.com/redpanda-data/redpanda-operator/operator/internal/observability"
	internalclient "github.com/redpanda-data/redpanda-operator/operator/pkg/client"
	"github.com/redpanda-data/redpanda-operator/operator/pkg/feature"
	"github.com/redpanda-data/redpanda-operator/pkg/multicluster"
)

// +kubebuilder:rbac:groups=cluster.redpanda.com,resources=brokers,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=cluster.redpanda.com,resources=brokers/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=cluster.redpanda.com,resources=brokers/finalizers,verbs=update
// +kubebuilder:rbac:groups="",resources=persistentvolumeclaims,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=persistentvolumes,verbs=get;list;patch
// +kubebuilder:rbac:groups="",resources=nodes,verbs=get

const brokerFinalizerName = "cluster.redpanda.com/broker-decommission"

const requeueShort = 2 * time.Second

type BrokerReconciler struct {
	Manager       multicluster.Manager
	ClientFactory internalclient.ClientFactory
	// UnbindPVCsAfter is the duration a pod must be stuck in Pending
	// with volume node-affinity conflict before PVC remediation fires.
	// Zero disables the remediation.
	UnbindPVCsAfter time.Duration
}

func SetupBrokerController(_ context.Context, mgr multicluster.Manager, clientFactory internalclient.ClientFactory, namespace string, unbindPVCsAfter time.Duration) error {
	return mcbuilder.ControllerManagedBy(mgr).WithOptions(ctrlcontroller.TypedOptions[mcreconcile.Request]{
		SkipNameValidation: ptr.To(true),
	}).For(
		&redpandav1alpha2.Broker{},
		mcbuilder.WithEngageWithLocalCluster(true),
		mcbuilder.WithEngageWithProviderClusters(true),
	).
		Owns(&corev1.Pod{}, mcbuilder.WithEngageWithLocalCluster(true), mcbuilder.WithEngageWithProviderClusters(true)).
		Owns(&corev1.PersistentVolumeClaim{}, mcbuilder.WithEngageWithLocalCluster(true), mcbuilder.WithEngageWithProviderClusters(true)).
		Complete(
			controller.FilterNamespaceReconciler(
				namespace,
				observability.Wrap[mcreconcile.Request](&BrokerReconciler{
					Manager:         mgr,
					ClientFactory:   clientFactory,
					UnbindPVCsAfter: unbindPVCsAfter,
				}, "Broker", periodicRequeue)))
}

type brokerReconciliationState struct {
	broker  *redpandav1alpha2.Broker
	pod     *corev1.Pod                  // nil when pod does not exist yet
	phase   redpandav1alpha2.BrokerPhase // empty = compute from pod status
	granted bool
}

type brokerReconcilerFn func(ctx context.Context, state *brokerReconciliationState, cluster cluster.Cluster) (ctrl.Result, error)

func (r *BrokerReconciler) fetchState(ctx context.Context, k8sClient client.Client, broker *redpandav1alpha2.Broker) (*brokerReconciliationState, error) {
	state := &brokerReconciliationState{
		broker:  broker,
		granted: hasValidRollGrant(ctx, broker),
	}

	var pod corev1.Pod
	err := k8sClient.Get(ctx, client.ObjectKey{Name: broker.PodName(), Namespace: broker.Namespace}, &pod)
	switch {
	case apierrors.IsNotFound(err):
		// state.pod remains nil
	case err != nil:
		return nil, err
	default:
		state.pod = &pod
	}

	return state, nil
}

func (r *BrokerReconciler) Reconcile(ctx context.Context, req mcreconcile.Request) (ctrl.Result, error) {
	l := log.FromContext(ctx).WithName("BrokerReconciler.Reconcile")
	l.Info("Reconciling", "object", req.NamespacedName.String(), "cluster", req.ClusterName)

	k8sCluster, err := r.Manager.GetCluster(ctx, req.ClusterName)
	if err != nil {
		return ctrl.Result{}, err
	}

	k8sClient := k8sCluster.GetClient()

	var broker redpandav1alpha2.Broker
	if err := k8sClient.Get(ctx, req.NamespacedName, &broker); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	if broker.DeletionTimestamp.IsZero() {
		if !controllerutil.ContainsFinalizer(&broker, brokerFinalizerName) {
			controllerutil.AddFinalizer(&broker, brokerFinalizerName)
			if err := k8sClient.Update(ctx, &broker); err != nil {
				return ctrl.Result{}, err
			}
		}
	} else {
		return r.reconcileDelete(ctx, l, k8sClient, &broker, broker.PodName())
	}

	state, err := r.fetchState(ctx, k8sClient, &broker)
	if err != nil {
		return ctrl.Result{}, err
	}

	reconcilers := []brokerReconcilerFn{
		r.reconcilePVCs,
		r.reconcilePod,
		r.reconcilePVCAdoption,
		r.reconcilePVAffinity,
		r.reconcilePodRotation,
		r.reconcileBrokerRegistration,
		r.reconcileDecommission,
	}

	for _, fn := range reconcilers {
		result, err := fn(ctx, state, k8sCluster)
		if err != nil {
			return ctrl.Result{}, err
		}
		if !result.IsZero() {
			return r.syncBrokerStatus(ctx, state, k8sCluster, result)
		}
	}

	return r.syncBrokerStatus(ctx, state, k8sCluster, ctrl.Result{})
}

func (r *BrokerReconciler) reconcilePVCs(ctx context.Context, state *brokerReconciliationState, cluster cluster.Cluster) (ctrl.Result, error) {
	broker := state.broker
	if broker.Spec.Decommission {
		return ctrl.Result{}, nil
	}

	l := log.FromContext(ctx)
	k8sClient := cluster.GetClient()
	scheme := cluster.GetScheme()
	podName := broker.PodName()

	for _, vct := range broker.Spec.Storage.VolumeClaimTemplates {
		pvcName := fmt.Sprintf("%s-%s", vct.Name, podName)
		var pvc corev1.PersistentVolumeClaim
		if err := k8sClient.Get(ctx, client.ObjectKey{Name: pvcName, Namespace: broker.Namespace}, &pvc); err != nil {
			if !apierrors.IsNotFound(err) {
				return ctrl.Result{}, err
			}
			pvc = corev1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{
					Name:      pvcName,
					Namespace: broker.Namespace,
					Labels:    broker.Spec.PodTemplate.Labels,
				},
				Spec: vct.Spec,
			}
			if err := controllerutil.SetControllerReference(broker, &pvc, scheme); err != nil {
				return ctrl.Result{}, err
			}
			l.Info("creating PVC", "name", pvcName)
			if err := k8sClient.Create(ctx, &pvc); err != nil {
				return ctrl.Result{}, err
			}
		}
	}
	return ctrl.Result{}, nil
}

func (r *BrokerReconciler) reconcilePod(ctx context.Context, state *brokerReconciliationState, cluster cluster.Cluster) (ctrl.Result, error) {
	l := log.FromContext(ctx)
	k8sClient := cluster.GetClient()
	scheme := cluster.GetScheme()
	broker := state.broker
	podName := broker.PodName()

	if state.pod == nil {
		if broker.Spec.Decommission {
			return ctrl.Result{}, nil
		}
		if !state.granted {
			l.Info("no roll-grant, skipping pod creation", "name", podName)
			state.phase = redpandav1alpha2.BrokerPhasePending
			return ctrl.Result{RequeueAfter: periodicRequeue}, nil
		}
		newPod := broker.BuildPod(podName)
		if err := controllerutil.SetControllerReference(broker, newPod, scheme); err != nil {
			return ctrl.Result{}, err
		}
		l.Info("creating pod", "name", podName)
		if err := k8sClient.Create(ctx, newPod); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{Requeue: true}, nil
	}

	pod := state.pod
	if ownerRef := metav1.GetControllerOf(pod); ownerRef != nil && !metav1.IsControlledBy(pod, broker) {
		l.Info("pod owned by another controller (shadow mode)", "owner", ownerRef.Kind+"/"+ownerRef.Name)
		state.phase = redpandav1alpha2.BrokerPhasePending
		return ctrl.Result{RequeueAfter: periodicRequeue}, nil
	}
	if metav1.GetControllerOf(pod) == nil {
		l.Info("adopting orphaned pod", "name", podName)
		if pod.Annotations == nil {
			pod.Annotations = map[string]string{}
		}
		if cs := broker.Spec.PodTemplate.Annotations["config.redpanda.com/checksum"]; cs != "" {
			pod.Annotations["config.redpanda.com/checksum"] = cs
		}
		if err := controllerutil.SetControllerReference(broker, pod, scheme); err != nil {
			return ctrl.Result{}, err
		}
		if err := k8sClient.Update(ctx, pod); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{Requeue: true}, nil
	}

	return ctrl.Result{}, nil
}

func (r *BrokerReconciler) reconcilePVCAdoption(ctx context.Context, state *brokerReconciliationState, cluster cluster.Cluster) (ctrl.Result, error) {
	if state.pod == nil {
		return ctrl.Result{}, nil
	}
	l := log.FromContext(ctx)
	k8sClient := cluster.GetClient()
	scheme := cluster.GetScheme()
	broker := state.broker

	for _, ec := range broker.Spec.Storage.ExistingClaims {
		var pvc corev1.PersistentVolumeClaim
		if err := k8sClient.Get(ctx, client.ObjectKey{Name: ec.Name, Namespace: broker.Namespace}, &pvc); err != nil {
			l.Info("could not get PVC for adoption", "name", ec.Name, "error", err)
			continue
		}
		if metav1.GetControllerOf(&pvc) != nil {
			continue
		}
		if err := controllerutil.SetControllerReference(broker, &pvc, scheme); err != nil {
			return ctrl.Result{}, err
		}
		if err := k8sClient.Update(ctx, &pvc); err != nil {
			return ctrl.Result{}, err
		}
		l.Info("adopted PVC", "name", ec.Name)
	}
	return ctrl.Result{}, nil
}

func (r *BrokerReconciler) reconcilePVAffinity(ctx context.Context, state *brokerReconciliationState, cluster cluster.Cluster) (ctrl.Result, error) {
	if state.pod == nil || !pvcunbinder.PodHasVolumeAffinityUnschedulable(state.pod) {
		return ctrl.Result{}, nil
	}
	l := log.FromContext(ctx)
	if !state.granted {
		l.Info("pod stuck on PV node affinity, waiting for roll-grant", "name", state.pod.Name)
		state.phase = redpandav1alpha2.BrokerPhaseStuck
		return ctrl.Result{RequeueAfter: periodicRequeue}, nil
	}
	k8sClient := cluster.GetClient()
	apiReader := cluster.GetAPIReader()
	remediated, err := r.remediatePVAffinity(ctx, l, k8sClient, apiReader, state.broker, state.pod)
	if err != nil {
		return ctrl.Result{}, err
	}
	if remediated {
		return ctrl.Result{Requeue: true}, nil
	}
	state.phase = redpandav1alpha2.BrokerPhaseStuck
	return ctrl.Result{RequeueAfter: periodicRequeue}, nil
}

func (r *BrokerReconciler) reconcilePodRotation(ctx context.Context, state *brokerReconciliationState, cluster cluster.Cluster) (ctrl.Result, error) {
	if state.pod == nil {
		return ctrl.Result{}, nil
	}
	broker := state.broker
	desiredChecksum := broker.Spec.PodTemplate.Annotations["config.redpanda.com/checksum"]
	podChecksum := state.pod.Annotations["config.redpanda.com/checksum"]
	if desiredChecksum == "" || podChecksum == desiredChecksum {
		return ctrl.Result{}, nil
	}

	l := log.FromContext(ctx)
	if !state.granted {
		l.Info("pod needs rotation but no roll-grant", "name", state.pod.Name)
		state.phase = redpandav1alpha2.BrokerPhaseRunning
		return ctrl.Result{RequeueAfter: periodicRequeue}, nil
	}
	if broker.Status.BrokerID != nil {
		drained, err := r.ensureDrained(ctx, broker)
		if err != nil {
			return ctrl.Result{}, fmt.Errorf("draining broker %d: %w", *broker.Status.BrokerID, err)
		}
		if !drained {
			l.Info("waiting for leadership drain before rotation", "brokerID", *broker.Status.BrokerID)
			state.phase = redpandav1alpha2.BrokerPhaseProvisioning
			return ctrl.Result{RequeueAfter: periodicRequeue}, nil
		}
	}
	l.Info("rotating pod", "name", state.pod.Name, "oldChecksum", podChecksum, "newChecksum", desiredChecksum)
	if err := cluster.GetClient().Delete(ctx, state.pod); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{Requeue: true}, nil
}

func (r *BrokerReconciler) reconcileBrokerRegistration(ctx context.Context, state *brokerReconciliationState, _ cluster.Cluster) (ctrl.Result, error) {
	if state.pod == nil || !isPodReady(state.pod) {
		return ctrl.Result{}, nil
	}

	l := log.FromContext(ctx)
	broker := state.broker
	podName := broker.PodName()

	if broker.Status.BrokerID == nil {
		brokerID, err := r.resolveBrokerID(ctx, broker, podName)
		if err != nil {
			l.Info("could not resolve broker ID, will retry", "error", err)
			return ctrl.Result{RequeueAfter: requeueShort}, nil
		}
		if brokerID != nil {
			broker.Status.BrokerID = brokerID
		}
	}

	if broker.Status.BrokerID != nil {
		currentID, err := r.resolveBrokerID(ctx, broker, podName)
		if err != nil {
			l.Info("could not resolve broker ID for continuity check", "error", err)
		} else if currentID != nil && *currentID != *broker.Status.BrokerID {
			l.Error(fmt.Errorf("node_id changed from %d to %d after rotation", *broker.Status.BrokerID, *currentID),
				"node_id mismatch — not disabling maintenance mode")
		} else {
			if err := r.disableMaintenanceMode(ctx, broker); err != nil {
				l.Info("could not disable maintenance mode", "error", err)
			}
		}
	}

	return ctrl.Result{}, nil
}

func (r *BrokerReconciler) reconcileDecommission(ctx context.Context, state *brokerReconciliationState, cluster cluster.Cluster) (ctrl.Result, error) {
	broker := state.broker
	if !broker.Spec.Decommission {
		return ctrl.Result{}, nil
	}

	if broker.Status.BrokerID == nil {
		state.phase = redpandav1alpha2.BrokerPhaseDecommissioning
		return ctrl.Result{}, nil
	}

	decommResult, err := r.executeDecommission(ctx, broker)
	if err != nil {
		return ctrl.Result{}, err
	}
	state.phase = decommResult.phase
	if decommResult.requeue {
		return ctrl.Result{RequeueAfter: periodicRequeue}, nil
	}

	if state.phase == redpandav1alpha2.BrokerPhaseDecommissioned {
		l := log.FromContext(ctx)
		k8sClient := cluster.GetClient()
		podName := broker.PodName()

		if state.pod != nil {
			l.Info("deleting pod after decommission", "name", podName)
			if err := k8sClient.Delete(ctx, state.pod); err != nil && !apierrors.IsNotFound(err) {
				return ctrl.Result{}, err
			}
		}
		for _, vct := range broker.Spec.Storage.VolumeClaimTemplates {
			pvcName := fmt.Sprintf("%s-%s", vct.Name, podName)
			var pvc corev1.PersistentVolumeClaim
			if err := k8sClient.Get(ctx, client.ObjectKey{Name: pvcName, Namespace: broker.Namespace}, &pvc); err != nil {
				if !apierrors.IsNotFound(err) {
					return ctrl.Result{}, err
				}
				continue
			}
			l.Info("deleting PVC after decommission", "name", pvcName)
			if err := k8sClient.Delete(ctx, &pvc); err != nil && !apierrors.IsNotFound(err) {
				return ctrl.Result{}, err
			}
		}
		for _, ec := range broker.Spec.Storage.ExistingClaims {
			var pvc corev1.PersistentVolumeClaim
			if err := k8sClient.Get(ctx, client.ObjectKey{Name: ec.Name, Namespace: broker.Namespace}, &pvc); err != nil {
				if !apierrors.IsNotFound(err) {
					return ctrl.Result{}, err
				}
				continue
			}
			l.Info("deleting PVC after decommission", "name", ec.Name)
			if err := k8sClient.Delete(ctx, &pvc); err != nil && !apierrors.IsNotFound(err) {
				return ctrl.Result{}, err
			}
		}
	}

	return ctrl.Result{}, nil
}

func (r *BrokerReconciler) syncBrokerStatus(ctx context.Context, state *brokerReconciliationState, k8sCluster cluster.Cluster, result ctrl.Result) (ctrl.Result, error) {
	broker := state.broker
	pod := state.pod
	if pod == nil {
		pod = &corev1.Pod{}
	}
	k8sClient := k8sCluster.GetClient()
	gen := broker.Generation

	phase := state.phase
	if phase == "" {
		phase = redpandav1alpha2.BrokerPhaseProvisioning
		if isPodReady(pod) {
			phase = redpandav1alpha2.BrokerPhaseRunning
		}
		for _, cond := range pod.Status.Conditions {
			if cond.Type == corev1.PodScheduled && cond.Status == corev1.ConditionFalse && cond.Reason == "Unschedulable" {
				phase = redpandav1alpha2.BrokerPhaseStuck
			}
		}
	}

	broker.Status.Phase = phase
	broker.Status.PodName = pod.Name
	broker.Status.PodIP = pod.Status.PodIP

	// Ready
	if isPodReady(pod) {
		apimeta.SetStatusCondition(&broker.Status.Conditions, metav1.Condition{
			Type: "Ready", Status: metav1.ConditionTrue, ObservedGeneration: gen,
			Reason: "PodReady", Message: "Pod is ready",
		})
	} else {
		apimeta.SetStatusCondition(&broker.Status.Conditions, metav1.Condition{
			Type: "Ready", Status: metav1.ConditionFalse, ObservedGeneration: gen,
			Reason: "PodNotReady", Message: "Pod is not ready",
		})
	}

	// PodScheduled
	podScheduled := metav1.Condition{
		Type: "PodScheduled", Status: metav1.ConditionFalse, ObservedGeneration: gen,
		Reason: "Unknown", Message: "Pod not found",
	}
	for _, c := range pod.Status.Conditions {
		if c.Type == corev1.PodScheduled {
			podScheduled.Status = metav1.ConditionStatus(c.Status)
			podScheduled.Reason = c.Reason
			podScheduled.Message = c.Message
			if podScheduled.Reason == "" {
				podScheduled.Reason = "Scheduled"
			}
			break
		}
	}
	apimeta.SetStatusCondition(&broker.Status.Conditions, podScheduled)

	// BrokerRegistered
	if broker.Status.BrokerID != nil {
		apimeta.SetStatusCondition(&broker.Status.Conditions, metav1.Condition{
			Type: "BrokerRegistered", Status: metav1.ConditionTrue, ObservedGeneration: gen,
			Reason: "Registered", Message: fmt.Sprintf("Broker ID %d", *broker.Status.BrokerID),
		})
	} else {
		apimeta.SetStatusCondition(&broker.Status.Conditions, metav1.Condition{
			Type: "BrokerRegistered", Status: metav1.ConditionFalse, ObservedGeneration: gen,
			Reason: "NotRegistered", Message: "Broker ID not yet discovered",
		})
	}

	// ConfigOutdated
	desiredChecksum := broker.Spec.PodTemplate.Annotations["config.redpanda.com/checksum"]
	podChecksum := pod.Annotations["config.redpanda.com/checksum"]
	if desiredChecksum != "" && podChecksum != desiredChecksum {
		apimeta.SetStatusCondition(&broker.Status.Conditions, metav1.Condition{
			Type: "ConfigOutdated", Status: metav1.ConditionTrue, ObservedGeneration: gen,
			Reason:  "ChecksumMismatch",
			Message: fmt.Sprintf("desired=%s current=%s", desiredChecksum, podChecksum),
		})
	} else {
		apimeta.SetStatusCondition(&broker.Status.Conditions, metav1.Condition{
			Type: "ConfigOutdated", Status: metav1.ConditionFalse, ObservedGeneration: gen,
			Reason: "Current", Message: "Pod config matches desired",
		})
	}

	// StorageBound
	allBound := true
	for _, vct := range broker.Spec.Storage.VolumeClaimTemplates {
		pvcName := fmt.Sprintf("%s-%s", vct.Name, broker.PodName())
		var pvc corev1.PersistentVolumeClaim
		if err := k8sClient.Get(ctx, client.ObjectKey{Name: pvcName, Namespace: broker.Namespace}, &pvc); err != nil || pvc.Status.Phase != corev1.ClaimBound {
			allBound = false
			break
		}
	}
	for _, ec := range broker.Spec.Storage.ExistingClaims {
		var pvc corev1.PersistentVolumeClaim
		if err := k8sClient.Get(ctx, client.ObjectKey{Name: ec.Name, Namespace: broker.Namespace}, &pvc); err != nil || pvc.Status.Phase != corev1.ClaimBound {
			allBound = false
			break
		}
	}
	if allBound {
		apimeta.SetStatusCondition(&broker.Status.Conditions, metav1.Condition{
			Type: "StorageBound", Status: metav1.ConditionTrue, ObservedGeneration: gen,
			Reason: "AllBound", Message: "All PVCs are bound",
		})
	} else {
		apimeta.SetStatusCondition(&broker.Status.Conditions, metav1.Condition{
			Type: "StorageBound", Status: metav1.ConditionFalse, ObservedGeneration: gen,
			Reason: "NotBound", Message: "One or more PVCs are not bound",
		})
	}

	if err := k8sClient.Status().Update(ctx, broker); err != nil {
		return ctrl.Result{}, err
	}
	if !result.IsZero() {
		return result, nil
	}
	return ctrl.Result{RequeueAfter: periodicRequeue}, nil
}

type decommissionResult struct {
	phase   redpandav1alpha2.BrokerPhase
	requeue bool
}

func (r *BrokerReconciler) executeDecommission(ctx context.Context, broker *redpandav1alpha2.Broker) (decommissionResult, error) {
	l := log.FromContext(ctx)
	brokerID := int(*broker.Status.BrokerID)

	admin, err := r.ClientFactory.RedpandaAdminClient(ctx, broker)
	if err != nil {
		return decommissionResult{phase: redpandav1alpha2.BrokerPhaseDecommissioning}, err
	}
	defer admin.Close()

	// Last-broker guard (RFC Q2).
	brokers, err := admin.Brokers(ctx)
	if err != nil {
		return decommissionResult{phase: redpandav1alpha2.BrokerPhaseDecommissioning}, err
	}
	if len(brokers) <= 1 {
		l.Info("blocking decommission: last broker in cluster", "brokerID", brokerID)
		return decommissionResult{phase: redpandav1alpha2.BrokerPhaseStuck}, nil
	}

	status, err := admin.DecommissionBrokerStatus(ctx, brokerID)
	if err != nil {
		if strings.Contains(err.Error(), "is not decommissioning") {
			l.Info("initiating decommission", "brokerID", brokerID)
			if err := admin.DecommissionBroker(ctx, brokerID); err != nil {
				return decommissionResult{phase: redpandav1alpha2.BrokerPhaseDecommissioning}, err
			}
			return decommissionResult{phase: redpandav1alpha2.BrokerPhaseDecommissioning, requeue: true}, nil
		}
		return decommissionResult{phase: redpandav1alpha2.BrokerPhaseDecommissioning}, err
	}

	if !status.Finished {
		l.Info("decommission in progress", "brokerID", brokerID)
		return decommissionResult{phase: redpandav1alpha2.BrokerPhaseDecommissioning, requeue: true}, nil
	}

	l.Info("decommission finished", "brokerID", brokerID)
	return decommissionResult{phase: redpandav1alpha2.BrokerPhaseDecommissioned}, nil
}

func (r *BrokerReconciler) reconcileDelete(ctx context.Context, l logr.Logger, k8sClient client.Client, broker *redpandav1alpha2.Broker, podName string) (ctrl.Result, error) {
	if !controllerutil.ContainsFinalizer(broker, brokerFinalizerName) {
		return ctrl.Result{}, nil
	}

	var pod corev1.Pod
	err := k8sClient.Get(ctx, client.ObjectKey{Name: podName, Namespace: broker.Namespace}, &pod)
	switch {
	case apierrors.IsNotFound(err):
		l.Info("pod already gone, removing finalizer")

	case err != nil:
		return ctrl.Result{}, err

	case !metav1.IsControlledBy(&pod, broker):
		l.Info("pod not owned by this Broker CR, removing finalizer (rollback case)", "owner", metav1.GetControllerOf(&pod))

	default:
		// Pod exists and is owned by us — decommission before cleanup.
		if broker.Status.BrokerID != nil {
			result, err := r.executeDecommission(ctx, broker)
			if err != nil {
				return ctrl.Result{}, err
			}
			broker.Status.Phase = result.phase
			if err := k8sClient.Status().Update(ctx, broker); err != nil {
				return ctrl.Result{}, err
			}
			if result.requeue {
				return ctrl.Result{RequeueAfter: periodicRequeue}, nil
			}
		}
		l.Info("deleting pod after decommission", "name", podName)
		if err := k8sClient.Delete(ctx, &pod); err != nil && !apierrors.IsNotFound(err) {
			return ctrl.Result{}, err
		}
	}

	controllerutil.RemoveFinalizer(broker, brokerFinalizerName)
	if err := k8sClient.Update(ctx, broker); err != nil {
		return ctrl.Result{}, err
	}
	l.Info("removed finalizer, Broker CR will be deleted")
	return ctrl.Result{}, nil
}

// ensureDrained enables maintenance mode and returns true when leadership drain
// is complete. Callers should requeue until this returns true.
func (r *BrokerReconciler) ensureDrained(ctx context.Context, broker *redpandav1alpha2.Broker) (bool, error) {
	l := log.FromContext(ctx)
	brokerID := int(*broker.Status.BrokerID)

	admin, err := r.ClientFactory.RedpandaAdminClient(ctx, broker)
	if err != nil {
		return false, err
	}
	defer admin.Close()

	brokers, err := admin.Brokers(ctx)
	if err != nil {
		return false, err
	}
	for _, b := range brokers {
		if b.NodeID != brokerID {
			continue
		}
		if b.Maintenance != nil && b.Maintenance.Finished != nil && *b.Maintenance.Finished {
			l.Info("leadership drain complete", "brokerID", brokerID)
			return true, nil
		}
		if b.Maintenance != nil && b.Maintenance.Draining {
			l.Info("leadership drain in progress", "brokerID", brokerID,
				"partitions", b.Maintenance.Partitions, "transferring", b.Maintenance.Transferring)
			return false, nil
		}
		// Not yet in maintenance mode — enable it.
		if err := admin.EnableMaintenanceMode(ctx, brokerID); err != nil {
			return false, err
		}
		l.Info("enabled maintenance mode", "brokerID", brokerID)
		return false, nil
	}
	// Broker not found in admin API — skip drain, let rotation proceed.
	return true, nil
}

// remediatePVAffinity handles the dead-node recovery path: when a pod
// can't schedule because its PVCs are bound to PVs pinned to a node
// that no longer exists, we delete the affected PVCs and pod so the
// next reconcile recreates everything on a live node.
//
// PV identification and Retain-patching is delegated to
// [pvcunbinder.DeadNodePVCs]. Only VolumeClaimTemplate PVCs are
// remediated — ExistingClaims are externally-managed and the controller
// doesn't own their spec, so those are left for the admin to handle.
//
// Returns true if remediation was performed (caller should requeue).
// Returns false if the timeout hasn't elapsed or the node still exists.
func (r *BrokerReconciler) remediatePVAffinity(ctx context.Context, l logr.Logger, k8sClient client.Client, apiReader client.Reader, broker *redpandav1alpha2.Broker, pod *corev1.Pod) (bool, error) {
	if r.UnbindPVCsAfter <= 0 {
		l.Info("PV affinity remediation disabled (unbind-pvcs-after=0)")
		return false, nil
	}

	// Timeout: only act after the pod has been stuck long enough.
	for _, cond := range pod.Status.Conditions {
		if cond.Type != corev1.PodScheduled || cond.Status != corev1.ConditionFalse {
			continue
		}
		if delta := r.UnbindPVCsAfter - time.Since(cond.LastTransitionTime.Time); delta > 0 {
			l.Info("PV affinity stuck but timeout not reached", "remaining", delta.Round(time.Second))
			return false, nil
		}
	}

	affectedPVCs, err := pvcunbinder.DeadNodePVCs(ctx, k8sClient, apiReader, pod)
	if err != nil {
		return false, err
	}
	if len(affectedPVCs) == 0 {
		return false, nil
	}

	// Skip ExistingClaims — the controller doesn't own their spec.
	existingClaimNames := map[string]bool{}
	for _, ec := range broker.Spec.Storage.ExistingClaims {
		existingClaimNames[ec.Name] = true
	}
	var remediable []corev1.PersistentVolumeClaim
	for _, pvc := range affectedPVCs {
		if existingClaimNames[pvc.Name] {
			l.Info("ExistingClaim PVC stuck on dead node, skipping (admin must handle)", "pvc", pvc.Name)
			continue
		}
		remediable = append(remediable, pvc)
	}
	if len(remediable) == 0 {
		return false, nil
	}

	for i := range remediable {
		l.Info("deleting PVC pinned to dead node", "pvc", remediable[i].Name)
		if err := k8sClient.Delete(ctx, &remediable[i]); err != nil && !apierrors.IsNotFound(err) {
			return false, fmt.Errorf("deleting PVC %s: %w", remediable[i].Name, err)
		}
	}

	l.Info("deleting pod for PV affinity remediation", "pod", pod.Name)
	if err := k8sClient.Delete(ctx, pod); err != nil && !apierrors.IsNotFound(err) {
		return false, fmt.Errorf("deleting pod %s: %w", pod.Name, err)
	}

	return true, nil
}

func (r *BrokerReconciler) disableMaintenanceMode(ctx context.Context, broker *redpandav1alpha2.Broker) error {
	admin, err := r.ClientFactory.RedpandaAdminClient(ctx, broker)
	if err != nil {
		return err
	}
	defer admin.Close()
	return admin.DisableMaintenanceMode(ctx, int(*broker.Status.BrokerID), false)
}

func (r *BrokerReconciler) resolveBrokerID(ctx context.Context, broker *redpandav1alpha2.Broker, podName string) (*int32, error) {
	admin, err := r.ClientFactory.RedpandaAdminClient(ctx, broker)
	if err != nil {
		return nil, err
	}
	defer admin.Close()

	brokers, err := admin.Brokers(ctx)
	if err != nil {
		return nil, err
	}
	for _, b := range brokers {
		if strings.Split(b.InternalRPCAddress, ".")[0] == podName {
			return ptr.To(int32(b.NodeID)), nil
		}
	}
	return nil, nil
}

// hasValidRollGrant returns true if the Broker CR carries a roll-grant
// annotation whose config-checksum portion matches the Broker's desired
// pod template checksum.
func hasValidRollGrant(ctx context.Context, broker *redpandav1alpha2.Broker) bool {
	grant := feature.RollGrant.Get(ctx, broker)
	if grant == "" {
		return false
	}
	grantChecksum, deadlineStr, ok := strings.Cut(grant, "/")
	if !ok {
		return false
	}
	desiredChecksum := broker.Spec.PodTemplate.Annotations["config.redpanda.com/checksum"]
	if grantChecksum != desiredChecksum {
		return false
	}
	deadline, err := strconv.ParseInt(deadlineStr, 10, 64)
	if err != nil {
		return false
	}
	return time.Now().Unix() < deadline
}

func isPodReady(pod *corev1.Pod) bool {
	for _, cond := range pod.Status.Conditions {
		if cond.Type == corev1.PodReady && cond.Status == corev1.ConditionTrue {
			return true
		}
	}
	return false
}
