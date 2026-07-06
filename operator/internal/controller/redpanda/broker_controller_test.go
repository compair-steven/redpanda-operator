// Copyright 2026 Redpanda Data, Inc.
//
// Use of this software is governed by the Business Source License
// included in the file licenses/BSL.md
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0

package redpanda_test

import (
	"context"
	"crypto/sha256"
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/redpanda-data/common-go/kube"
	"github.com/redpanda-data/common-go/otelutil/log"
	"github.com/redpanda-data/common-go/otelutil/trace"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/yaml"

	redpandav1alpha2 "github.com/redpanda-data/redpanda-operator/operator/api/redpanda/v1alpha2"
	crds "github.com/redpanda-data/redpanda-operator/operator/config/crd/bases"
	"github.com/redpanda-data/redpanda-operator/operator/internal/controller"
	"github.com/redpanda-data/redpanda-operator/operator/internal/controller/redpanda"
	"github.com/redpanda-data/redpanda-operator/operator/internal/lifecycle"
	"github.com/redpanda-data/redpanda-operator/operator/internal/testenv"
	internalclient "github.com/redpanda-data/redpanda-operator/operator/pkg/client"
	"github.com/redpanda-data/redpanda-operator/pkg/multicluster"
	"github.com/redpanda-data/redpanda-operator/pkg/testutil"
)

func TestIntegrationBrokerController(t *testing.T) {
	testutil.SkipIfNotIntegration(t)
	suite.Run(t, new(BrokerControllerSuite))
}

type BrokerControllerSuite struct {
	suite.Suite

	env           *testenv.Env
	clientFactory internalclient.ClientFactory
}

var _ suite.SetupAllSuite = (*BrokerControllerSuite)(nil)

func (s *BrokerControllerSuite) setup() (*testing.T, context.Context, context.CancelFunc, client.Client) {
	t := s.T()
	t.Parallel()
	ctx, cancel := context.WithTimeout(trace.Test(t), 15*time.Minute)
	ns := s.env.CreateTestNamespace(t)
	return t, ctx, cancel, ns.Client
}

func (s *BrokerControllerSuite) SetupSuite() {
	t := s.T()
	ctx := trace.Test(t)

	importImages := []string{
		"localhost/redpanda-operator:dev",
		"ghcr.io/loft-sh/vcluster-pro:0.31.2",
		"registry.k8s.io/kube-controller-manager:v1.32.13",
		"registry.k8s.io/kube-apiserver:v1.32.13",
		"quay.io/jetstack/cert-manager-controller:v1.17.2",
		"quay.io/jetstack/cert-manager-cainjector:v1.17.2",
		"quay.io/jetstack/cert-manager-webhook:v1.17.2",
		"coredns/coredns:1.11.1",
	}
	if repo := os.Getenv("TEST_REDPANDA_REPO"); repo != "" {
		if version := os.Getenv("TEST_REDPANDA_VERSION"); version != "" {
			importImages = append(importImages, fmt.Sprintf("%s:%s", repo, version))
		}
	}

	s.env = testenv.New(t, testenv.Options{
		Scheme:             controller.V2Scheme,
		CRDs:               crds.All(),
		Logger:             log.FromContext(ctx),
		SkipVCluster:       true,
		WatchAllNamespaces: true,
		ImportImages:       importImages,
	})

	suiteClient := s.env.Client()

	s.env.SetupManager(s.setupRBAC(ctx, suiteClient), func(mgr multicluster.Manager) error {
		dialer := kube.NewPodDialer(mgr.GetLocalManager().GetConfig())
		s.clientFactory = internalclient.NewFactory(mgr, nil).WithDialer(dialer.DialContext)

		require.NoError(t, (&redpanda.NodePoolReconciler{
			Manager: mgr,
		}).SetupWithManager(ctx, mgr, ""))

		require.NoError(t, (&redpanda.RedpandaReconciler{
			Manager:       mgr,
			ClientFactory: s.clientFactory,
			LifecycleClient: lifecycle.NewResourceClient(mgr, lifecycle.V2ResourceManagers(
				lifecycle.Image{Repository: os.Getenv("TEST_REDPANDA_REPO"), Tag: os.Getenv("TEST_REDPANDA_VERSION")},
				lifecycle.Image{Repository: "localhost/redpanda-operator", Tag: "dev"},
				lifecycle.CloudSecretsFlags{CloudSecretsEnabled: false},
			)),
			UseNodePools: true,
		}).SetupWithManager(ctx, mgr, ""))

		return redpanda.SetupBrokerController(ctx, mgr, s.clientFactory, "", 60*time.Second)
	})
}

func (s *BrokerControllerSuite) setupRBAC(ctx context.Context, c client.Client) string {
	t := s.T()

	roles, err := kube.DecodeYAML(operatorRBAC, c.Scheme())
	require.NoError(t, err)

	role := roles[1].(*rbacv1.Role)
	clusterRole := roles[0].(*rbacv1.ClusterRole)

	clusterRole.Rules = append(clusterRole.Rules, role.Rules...)
	clusterRole.Rules = append(clusterRole.Rules, rbacv1.PolicyRule{
		APIGroups: []string{""},
		Resources: []string{"pods/portforward"},
		Verbs:     []string{"*"},
	}, rbacv1.PolicyRule{
		APIGroups: []string{""},
		Resources: []string{"pods"},
		Verbs:     []string{"get", "list"},
	})

	name := "testenv-" + testenv.RandString(6)
	clusterRole.Name = name

	s.applyAndWait(t, ctx, c, clusterRole)
	s.applyAndWait(t, ctx, c,
		&corev1.ServiceAccount{
			ObjectMeta: metav1.ObjectMeta{
				Name: name,
			},
		},
		&rbacv1.ClusterRoleBinding{
			ObjectMeta: metav1.ObjectMeta{
				Name: name,
			},
			Subjects: []rbacv1.Subject{
				{Kind: "ServiceAccount", Namespace: s.env.Namespace(), Name: name},
			},
			RoleRef: rbacv1.RoleRef{
				APIGroup: "rbac.authorization.k8s.io",
				Kind:     "ClusterRole",
				Name:     clusterRole.Name,
			},
		},
	)

	return name
}

// TestFinalizerPodGone verifies that deleting a Broker CR whose pod doesn't
// exist removes the finalizer and lets the CR be garbage-collected.
func (s *BrokerControllerSuite) TestFinalizerPodGone() {
	t, ctx, cancel, c := s.setup()
	defer cancel()

	broker := s.minimalBroker("no-such-cluster")
	require.NoError(t, c.Create(ctx, broker))

	s.waitForFinalizer(t, ctx, c, broker)

	require.NoError(t, c.Delete(ctx, broker))

	s.waitForDeletion(t, ctx, c, broker)
}

// TestFinalizerPodNotOwned verifies the rollback case: if the pod exists but is
// not owned by the Broker CR, the finalizer is removed without decommissioning,
// and the pod survives.
func (s *BrokerControllerSuite) TestFinalizerPodNotOwned() {
	t, ctx, cancel, c := s.setup()
	defer cancel()

	// The Broker's PodName() returns "<clusterRef.Name>-<networkIndex>".
	clusterName := "rollback-" + testenv.RandString(4)
	podName := clusterName + "-0"

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: podName,
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{
				Name:    "redpanda",
				Image:   "busybox",
				Command: []string{"sleep", "3600"},
			}},
		},
	}
	require.NoError(t, c.Create(ctx, pod))

	broker := s.minimalBroker(clusterName)
	require.NoError(t, c.Create(ctx, broker))

	s.waitForFinalizer(t, ctx, c, broker)

	require.NoError(t, c.Delete(ctx, broker))

	s.waitForDeletion(t, ctx, c, broker)

	// Pod must still exist.
	var surviving corev1.Pod
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(pod), &surviving))
	require.Equal(t, podName, surviving.Name)
}

// TestFinalizerDecommission verifies the full decommission-on-delete path:
// create a real Redpanda cluster, migrate pods to Broker CRs, then delete one
// Broker CR and verify it decommissions, deletes its pod, and removes the
// finalizer.
func (s *BrokerControllerSuite) TestFinalizerDecommission() {
	t, ctx, cancel, c := s.setup()
	defer cancel()

	rp := s.minimalRP()
	rp.Spec.ClusterSpec.Statefulset.Replicas = ptr.To(3)

	s.applyAndWait(t, ctx, c, rp)

	// Orphan-delete the StatefulSet so pods survive.
	var sts client.ObjectList
	_ = sts
	stsKey := client.ObjectKey{Name: rp.Name, Namespace: rp.Namespace}
	var stsObj client.Object
	{
		var found appsv1.StatefulSet
		require.NoError(t, c.Get(ctx, stsKey, &found))
		stsObj = &found
	}
	require.NoError(t, c.Delete(ctx, stsObj, client.PropagationPolicy(metav1.DeletePropagationOrphan)))

	// Pause reconciliation so the Redpanda controller doesn't recreate the STS.
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(rp), rp))
	patch := client.MergeFrom(rp.DeepCopy())
	if rp.Annotations == nil {
		rp.Annotations = map[string]string{}
	}
	rp.Annotations["cluster.redpanda.com/managed"] = "false"
	require.NoError(t, c.Patch(ctx, rp, patch))

	// Create Broker CRs for all 3 pods.
	var brokers []*redpandav1alpha2.Broker
	for i := range 3 {
		podName := fmt.Sprintf("%s-%d", rp.Name, i)
		var pod corev1.Pod
		require.NoError(t, c.Get(ctx, client.ObjectKey{Name: podName, Namespace: rp.Namespace}, &pod))

		podSpec := pod.Spec
		podSpec.NodeName = ""

		specBytes, err := yaml.Marshal(podSpec)
		require.NoError(t, err)
		checksum := fmt.Sprintf("%x", sha256.Sum256(specBytes))

		var existingClaims []redpandav1alpha2.ExistingClaim
		for _, vol := range pod.Spec.Volumes {
			if vol.PersistentVolumeClaim != nil {
				existingClaims = append(existingClaims, redpandav1alpha2.ExistingClaim{
					Name: vol.PersistentVolumeClaim.ClaimName,
				})
			}
		}

		broker := &redpandav1alpha2.Broker{
			ObjectMeta: metav1.ObjectMeta{
				Name: fmt.Sprintf("%s-%d", rp.Name, i),
			},
			Spec: redpandav1alpha2.BrokerSpec{
				ClusterRef:   redpandav1alpha2.ClusterRef{Name: rp.Name},
				NetworkIndex: ptr.To(int32(i)),
				PodTemplate: redpandav1alpha2.BrokerPodTemplate{
					Labels:      pod.Labels,
					Annotations: map[string]string{"config.redpanda.com/checksum": checksum},
					Spec:        podSpec,
				},
				Storage: redpandav1alpha2.BrokerStorage{
					ExistingClaims: existingClaims,
				},
			},
		}
		require.NoError(t, c.Create(ctx, broker))
		brokers = append(brokers, broker)
	}

	// Grant roll-grants to all brokers.
	deadline := strconv.FormatInt(time.Now().Add(10*time.Minute).Unix(), 10)
	for _, b := range brokers {
		require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(b), b))
		p := client.MergeFrom(b.DeepCopy())
		if b.Annotations == nil {
			b.Annotations = map[string]string{}
		}
		checksum := b.Spec.PodTemplate.Annotations["config.redpanda.com/checksum"]
		b.Annotations["operator.redpanda.com/roll-grant"] = checksum + "/" + deadline
		require.NoError(t, c.Patch(ctx, b, p))
	}

	// Wait for all brokers to reach Running.
	for _, b := range brokers {
		s.waitForPhase(t, ctx, c, b, redpandav1alpha2.BrokerPhaseRunning)
	}

	// Verify the admin API sees 3 brokers.
	admin, err := s.clientFactory.RedpandaAdminClient(ctx, brokers[0])
	require.NoError(t, err)

	require.EventuallyWithT(t, func(ct *assert.CollectT) {
		bs, err := admin.Brokers(ctx)
		assert.NoError(ct, err)
		assert.Len(ct, bs, 3)
	}, 2*time.Minute, 5*time.Second)

	// Delete broker-2 (the last one) — this triggers the finalizer path.
	target := brokers[2]
	require.NoError(t, c.Delete(ctx, target))

	// The Broker CR should be fully deleted (finalizer removed after decommission).
	s.waitForDeletion(t, ctx, c, target)

	// The pod should be gone (may take time for kubelet to terminate it).
	require.EventuallyWithT(t, func(ct *assert.CollectT) {
		var deletedPod corev1.Pod
		err := c.Get(ctx, client.ObjectKey{Name: fmt.Sprintf("%s-2", rp.Name), Namespace: rp.Namespace}, &deletedPod)
		assert.True(ct, apierrors.IsNotFound(err), "expected pod to be deleted, got: %v", err)
	}, 2*time.Minute, 5*time.Second)

	// Admin API should show 2 brokers.
	require.EventuallyWithT(t, func(ct *assert.CollectT) {
		bs, err := admin.Brokers(ctx)
		assert.NoError(ct, err)
		assert.Len(ct, bs, 2)
	}, 5*time.Minute, 5*time.Second)

	admin.Close()
}

// TestSpecDecommission verifies the spec-driven decommission path:
// create a real Redpanda cluster, migrate pods to Broker CRs, then set
// spec.decommission=true on one Broker CR and verify it decommissions,
// deletes its pod and PVCs, and reaches Decommissioned phase.
func (s *BrokerControllerSuite) TestSpecDecommission() {
	t, ctx, cancel, c := s.setup()
	defer cancel()

	rp := s.minimalRP()
	rp.Spec.ClusterSpec.Statefulset.Replicas = ptr.To(3)

	s.applyAndWait(t, ctx, c, rp)

	// Orphan-delete the StatefulSet so pods survive.
	var found appsv1.StatefulSet
	require.NoError(t, c.Get(ctx, client.ObjectKey{Name: rp.Name, Namespace: rp.Namespace}, &found))
	require.NoError(t, c.Delete(ctx, &found, client.PropagationPolicy(metav1.DeletePropagationOrphan)))

	// Pause Redpanda reconciliation.
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(rp), rp))
	patch := client.MergeFrom(rp.DeepCopy())
	if rp.Annotations == nil {
		rp.Annotations = map[string]string{}
	}
	rp.Annotations["cluster.redpanda.com/managed"] = "false"
	require.NoError(t, c.Patch(ctx, rp, patch))

	// Create Broker CRs for all 3 pods.
	var brokers []*redpandav1alpha2.Broker
	for i := range 3 {
		podName := fmt.Sprintf("%s-%d", rp.Name, i)
		var pod corev1.Pod
		require.NoError(t, c.Get(ctx, client.ObjectKey{Name: podName, Namespace: rp.Namespace}, &pod))

		podSpec := pod.Spec
		podSpec.NodeName = ""

		specBytes, err := yaml.Marshal(podSpec)
		require.NoError(t, err)
		checksum := fmt.Sprintf("%x", sha256.Sum256(specBytes))

		var existingClaims []redpandav1alpha2.ExistingClaim
		for _, vol := range pod.Spec.Volumes {
			if vol.PersistentVolumeClaim != nil {
				existingClaims = append(existingClaims, redpandav1alpha2.ExistingClaim{
					Name: vol.PersistentVolumeClaim.ClaimName,
				})
			}
		}

		broker := &redpandav1alpha2.Broker{
			ObjectMeta: metav1.ObjectMeta{
				Name: fmt.Sprintf("%s-%d", rp.Name, i),
			},
			Spec: redpandav1alpha2.BrokerSpec{
				ClusterRef:   redpandav1alpha2.ClusterRef{Name: rp.Name},
				NetworkIndex: ptr.To(int32(i)),
				PodTemplate: redpandav1alpha2.BrokerPodTemplate{
					Labels:      pod.Labels,
					Annotations: map[string]string{"config.redpanda.com/checksum": checksum},
					Spec:        podSpec,
				},
				Storage: redpandav1alpha2.BrokerStorage{
					ExistingClaims: existingClaims,
				},
			},
		}
		require.NoError(t, c.Create(ctx, broker))
		brokers = append(brokers, broker)
	}

	// Grant roll-grants to all brokers.
	deadline := strconv.FormatInt(time.Now().Add(10*time.Minute).Unix(), 10)
	for _, b := range brokers {
		require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(b), b))
		p := client.MergeFrom(b.DeepCopy())
		if b.Annotations == nil {
			b.Annotations = map[string]string{}
		}
		checksum := b.Spec.PodTemplate.Annotations["config.redpanda.com/checksum"]
		b.Annotations["operator.redpanda.com/roll-grant"] = checksum + "/" + deadline
		require.NoError(t, c.Patch(ctx, b, p))
	}

	// Wait for all brokers to reach Running.
	for _, b := range brokers {
		s.waitForPhase(t, ctx, c, b, redpandav1alpha2.BrokerPhaseRunning)
	}

	// Verify the admin API sees 3 brokers.
	admin, err := s.clientFactory.RedpandaAdminClient(ctx, brokers[0])
	require.NoError(t, err)

	require.EventuallyWithT(t, func(ct *assert.CollectT) {
		bs, err := admin.Brokers(ctx)
		assert.NoError(ct, err)
		assert.Len(ct, bs, 3)
	}, 2*time.Minute, 5*time.Second)

	// Set spec.decommission=true on broker-2.
	target := brokers[2]
	targetPodName := fmt.Sprintf("%s-2", rp.Name)

	// Record PVC names for later.
	var targetPVCNames []string
	for _, ec := range target.Spec.Storage.ExistingClaims {
		targetPVCNames = append(targetPVCNames, ec.Name)
	}
	require.NotEmpty(t, targetPVCNames)

	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(target), target))
	p := client.MergeFrom(target.DeepCopy())
	target.Spec.Decommission = true
	require.NoError(t, c.Patch(ctx, target, p))

	// Wait for Decommissioned phase.
	s.waitForPhase(t, ctx, c, target, redpandav1alpha2.BrokerPhaseDecommissioned)

	// The pod should be deleted.
	require.EventuallyWithT(t, func(ct *assert.CollectT) {
		var deletedPod corev1.Pod
		err := c.Get(ctx, client.ObjectKey{Name: targetPodName, Namespace: rp.Namespace}, &deletedPod)
		assert.True(ct, apierrors.IsNotFound(err), "expected pod to be deleted, got: %v", err)
	}, 2*time.Minute, 5*time.Second)

	// The PVCs should be deleted.
	for _, pvcName := range targetPVCNames {
		require.EventuallyWithT(t, func(ct *assert.CollectT) {
			var pvc corev1.PersistentVolumeClaim
			err := c.Get(ctx, client.ObjectKey{Name: pvcName, Namespace: rp.Namespace}, &pvc)
			assert.True(ct, apierrors.IsNotFound(err), "expected PVC %q to be deleted, got: %v", pvcName, err)
		}, 2*time.Minute, 5*time.Second)
	}

	// Admin API should show 2 brokers.
	require.EventuallyWithT(t, func(ct *assert.CollectT) {
		bs, err := admin.Brokers(ctx)
		assert.NoError(ct, err)
		assert.Len(ct, bs, 2)
	}, 5*time.Minute, 5*time.Second)

	// The Broker CR should still exist (not deleted, just decommissioned).
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(target), target))
	assert.Equal(t, redpandav1alpha2.BrokerPhaseDecommissioned, target.Status.Phase)

	admin.Close()
}

// TestPVAffinityRemediation verifies the dead-node recovery path:
// create a Redpanda cluster, migrate to Broker CRs, delete a k3d node,
// force-delete the stuck pod, and assert the Broker controller reports
// Stuck then — once granted a roll — remediates and recovers.
func (s *BrokerControllerSuite) TestPVAffinityRemediation() {
	t, ctx, cancel, c := s.setup()
	defer cancel()

	rp := s.minimalRP()
	rp.Spec.ClusterSpec.Statefulset.Replicas = ptr.To(3)

	s.applyAndWait(t, ctx, c, rp)

	// Orphan-delete the StatefulSet so pods survive.
	var found appsv1.StatefulSet
	require.NoError(t, c.Get(ctx, client.ObjectKey{Name: rp.Name, Namespace: rp.Namespace}, &found))
	require.NoError(t, c.Delete(ctx, &found, client.PropagationPolicy(metav1.DeletePropagationOrphan)))

	// Pause Redpanda reconciliation.
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(rp), rp))
	patch := client.MergeFrom(rp.DeepCopy())
	if rp.Annotations == nil {
		rp.Annotations = map[string]string{}
	}
	rp.Annotations["cluster.redpanda.com/managed"] = "false"
	require.NoError(t, c.Patch(ctx, rp, patch))

	// Create Broker CRs for all 3 pods.
	// Use VolumeClaimTemplates (not ExistingClaims) so the controller can
	// recreate PVCs after PV-affinity remediation deletes them.
	var brokers []*redpandav1alpha2.Broker
	for i := range 3 {
		podName := fmt.Sprintf("%s-%d", rp.Name, i)
		var pod corev1.Pod
		require.NoError(t, c.Get(ctx, client.ObjectKey{Name: podName, Namespace: rp.Namespace}, &pod))

		podSpec := pod.Spec
		podSpec.NodeName = ""

		specBytes, err := yaml.Marshal(podSpec)
		require.NoError(t, err)
		checksum := fmt.Sprintf("%x", sha256.Sum256(specBytes))

		var vcts []redpandav1alpha2.BrokerVolumeClaim
		for _, vol := range pod.Spec.Volumes {
			if vol.PersistentVolumeClaim == nil {
				continue
			}
			pvcName := vol.PersistentVolumeClaim.ClaimName
			vctName := strings.TrimSuffix(pvcName, "-"+podName)

			var pvc corev1.PersistentVolumeClaim
			require.NoError(t, c.Get(ctx, client.ObjectKey{Name: pvcName, Namespace: rp.Namespace}, &pvc))

			pvcSpec := pvc.Spec
			pvcSpec.VolumeName = ""
			vcts = append(vcts, redpandav1alpha2.BrokerVolumeClaim{
				Name: vctName,
				Spec: pvcSpec,
			})
		}

		broker := &redpandav1alpha2.Broker{
			ObjectMeta: metav1.ObjectMeta{
				Name: fmt.Sprintf("%s-%d", rp.Name, i),
			},
			Spec: redpandav1alpha2.BrokerSpec{
				ClusterRef:   redpandav1alpha2.ClusterRef{Name: rp.Name},
				NetworkIndex: ptr.To(int32(i)),
				PodTemplate: redpandav1alpha2.BrokerPodTemplate{
					Labels:      pod.Labels,
					Annotations: map[string]string{"config.redpanda.com/checksum": checksum},
					Spec:        podSpec,
				},
				Storage: redpandav1alpha2.BrokerStorage{
					VolumeClaimTemplates: vcts,
				},
			},
		}
		require.NoError(t, c.Create(ctx, broker))
		brokers = append(brokers, broker)
	}

	// Grant roll-grants to all brokers.
	deadline := strconv.FormatInt(time.Now().Add(30*time.Minute).Unix(), 10)
	for _, b := range brokers {
		require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(b), b))
		p := client.MergeFrom(b.DeepCopy())
		if b.Annotations == nil {
			b.Annotations = map[string]string{}
		}
		checksum := b.Spec.PodTemplate.Annotations["config.redpanda.com/checksum"]
		b.Annotations["operator.redpanda.com/roll-grant"] = checksum + "/" + deadline
		require.NoError(t, c.Patch(ctx, b, p))
	}

	// Wait for all brokers to reach Running.
	for _, b := range brokers {
		s.waitForPhase(t, ctx, c, b, redpandav1alpha2.BrokerPhaseRunning)
	}

	// Pick the target broker and find which node its pod is on.
	target := brokers[0]
	var targetPod corev1.Pod
	require.NoError(t, c.Get(ctx, client.ObjectKey{Name: target.PodName(), Namespace: target.Namespace}, &targetPod))
	targetNode := targetPod.Spec.NodeName
	require.NotEmpty(t, targetNode, "target pod must be scheduled")
	t.Logf("target pod %q is on node %q", targetPod.Name, targetNode)

	// Record the original PVC names for later comparison.
	var originalPVCNames []string
	for _, vol := range targetPod.Spec.Volumes {
		if vol.PersistentVolumeClaim != nil {
			originalPVCNames = append(originalPVCNames, vol.PersistentVolumeClaim.ClaimName)
		}
	}
	require.NotEmpty(t, originalPVCNames, "target pod must have PVCs")

	// Record original PV names bound to these PVCs.
	originalPVNames := map[string]string{} // pvcName -> pvName
	for _, name := range originalPVCNames {
		var pvc corev1.PersistentVolumeClaim
		require.NoError(t, c.Get(ctx, client.ObjectKey{Name: name, Namespace: target.Namespace}, &pvc))
		require.NotEmpty(t, pvc.Spec.VolumeName, "PVC %q must be bound", name)
		originalPVNames[name] = pvc.Spec.VolumeName
	}

	// Delete the k3d node.
	t.Logf("deleting k3d node %q", targetNode)
	require.NoError(t, s.env.Host().DeleteNode(targetNode))

	// Delete the Kubernetes Node object so the Broker controller sees it as gone.
	var nodeObj corev1.Node
	require.EventuallyWithT(t, func(ct *assert.CollectT) {
		// The node might take a moment to be reported as not-ready.
		err := c.Get(ctx, client.ObjectKey{Name: targetNode}, &nodeObj)
		if !assert.NoError(ct, err) {
			return
		}
		assert.NoError(ct, c.Delete(ctx, &nodeObj))
	}, 1*time.Minute, 2*time.Second)

	// Force-delete the pod stuck in Terminating (kubelet on dead node can't confirm).
	require.EventuallyWithT(t, func(ct *assert.CollectT) {
		var pod corev1.Pod
		err := c.Get(ctx, client.ObjectKey{Name: targetPod.Name, Namespace: targetPod.Namespace}, &pod)
		if apierrors.IsNotFound(err) {
			return
		}
		assert.NoError(ct, err)
		assert.NoError(ct, c.Delete(ctx, &pod, client.GracePeriodSeconds(0)))
	}, 2*time.Minute, 2*time.Second)

	// Wait for Broker to report Stuck (pod recreated but can't schedule due to PV affinity).
	t.Log("waiting for Broker to report Stuck")
	s.waitForPhase(t, ctx, c, target, redpandav1alpha2.BrokerPhaseStuck)

	// Grant a fresh roll-grant for the remediation.
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(target), target))
	p := client.MergeFrom(target.DeepCopy())
	if target.Annotations == nil {
		target.Annotations = map[string]string{}
	}
	checksum := target.Spec.PodTemplate.Annotations["config.redpanda.com/checksum"]
	target.Annotations["operator.redpanda.com/roll-grant"] = checksum + "/" + strconv.FormatInt(time.Now().Add(30*time.Minute).Unix(), 10)
	require.NoError(t, c.Patch(ctx, target, p))

	// Create a replacement k3d node so the pod has somewhere to schedule.
	t.Log("creating replacement k3d node")
	require.NoError(t, s.env.Host().CreateNode())

	// Wait for the broker to recover to Running.
	t.Log("waiting for Broker to recover to Running")
	s.waitForPhase(t, ctx, c, target, redpandav1alpha2.BrokerPhaseRunning)

	// Verify remediation happened: the old PVs should have Retain policy.
	for pvcName, pvName := range originalPVNames {
		var pv corev1.PersistentVolume
		require.NoError(t, c.Get(ctx, client.ObjectKey{Name: pvName}, &pv),
			"original PV %q (from PVC %q) should still exist", pvName, pvcName)
		assert.Equal(t, corev1.PersistentVolumeReclaimRetain, pv.Spec.PersistentVolumeReclaimPolicy,
			"original PV %q should have been patched to Retain", pvName)
	}

	// The target pod should now be on a different node.
	var recoveredPod corev1.Pod
	require.NoError(t, c.Get(ctx, client.ObjectKey{Name: target.PodName(), Namespace: target.Namespace}, &recoveredPod))
	assert.NotEqual(t, targetNode, recoveredPod.Spec.NodeName,
		"recovered pod should be on a different node")
	t.Logf("recovered pod %q is now on node %q (was %q)", recoveredPod.Name, recoveredPod.Spec.NodeName, targetNode)
}

// --- helpers ---

func (s *BrokerControllerSuite) minimalBroker(clusterName string) *redpandav1alpha2.Broker {
	return &redpandav1alpha2.Broker{
		ObjectMeta: metav1.ObjectMeta{
			Name: clusterName + "-0",
		},
		Spec: redpandav1alpha2.BrokerSpec{
			ClusterRef:   redpandav1alpha2.ClusterRef{Name: clusterName},
			NetworkIndex: ptr.To(int32(0)),
			PodTemplate: redpandav1alpha2.BrokerPodTemplate{
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{
						Name:    "redpanda",
						Image:   "busybox",
						Command: []string{"sleep", "3600"},
					}},
				},
			},
		},
	}
}

func (s *BrokerControllerSuite) minimalRP() *redpandav1alpha2.Redpanda {
	rp := &redpandav1alpha2.Redpanda{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "rp-" + testenv.RandString(6),
			Annotations: make(map[string]string),
		},
		Spec: redpandav1alpha2.MinimalRedpandaSpec(),
	}
	rp.Spec.ClusterSpec.Image.Repository = ptr.To(os.Getenv("TEST_REDPANDA_REPO"))
	return rp
}

func (s *BrokerControllerSuite) waitForFinalizer(t testing.TB, ctx context.Context, c client.Client, broker *redpandav1alpha2.Broker) {
	require.EventuallyWithT(t, func(ct *assert.CollectT) {
		assert.NoError(ct, c.Get(ctx, client.ObjectKeyFromObject(broker), broker))
		assert.True(ct, controllerutil.ContainsFinalizer(broker, "cluster.redpanda.com/broker-decommission"),
			"broker %q missing finalizer", broker.Name)
	}, 2*time.Minute, time.Second)
}

func (s *BrokerControllerSuite) waitForDeletion(t testing.TB, ctx context.Context, c client.Client, broker *redpandav1alpha2.Broker) {
	err := wait.PollUntilContextTimeout(ctx, 2*time.Second, 5*time.Minute, false, func(ctx context.Context) (bool, error) {
		err := c.Get(ctx, client.ObjectKeyFromObject(broker), broker)
		if apierrors.IsNotFound(err) {
			return true, nil
		}
		if err != nil {
			return false, err
		}
		t.Logf("Broker %q still exists (phase=%s, finalizers=%v)", broker.Name, broker.Status.Phase, broker.Finalizers)
		return false, nil
	})
	require.NoError(t, err, "Broker %q was not deleted", broker.Name)
}

func (s *BrokerControllerSuite) waitForPhase(t testing.TB, ctx context.Context, c client.Client, broker *redpandav1alpha2.Broker, phase redpandav1alpha2.BrokerPhase) {
	require.EventuallyWithT(t, func(ct *assert.CollectT) {
		assert.NoError(ct, c.Get(ctx, client.ObjectKeyFromObject(broker), broker))
		t.Logf("Broker %q phase=%s (want %s)", broker.Name, broker.Status.Phase, phase)
		assert.Equal(ct, phase, broker.Status.Phase)
	}, 5*time.Minute, 5*time.Second)
}

func (s *BrokerControllerSuite) applyAndWait(t testing.TB, ctx context.Context, c client.Client, objs ...client.Object) {
	for _, obj := range objs {
		gvk, err := c.GroupVersionKindFor(obj)
		require.NoError(t, err)
		obj.SetManagedFields(nil)
		obj.SetResourceVersion("")
		obj.GetObjectKind().SetGroupVersionKind(gvk)
		require.NoError(t, c.Patch(ctx, obj, client.Apply, client.ForceOwnership, client.FieldOwner("tests"))) //nolint:staticcheck // TODO: migrate to client.Client.Apply()
	}
	for _, obj := range objs {
		switch obj := obj.(type) {
		case *redpandav1alpha2.Redpanda:
			err := wait.PollUntilContextTimeout(ctx, 5*time.Second, 10*time.Minute, false, func(ctx context.Context) (bool, error) {
				if err := c.Get(ctx, client.ObjectKeyFromObject(obj), obj); err != nil {
					return false, err
				}
				for _, cond := range obj.Status.Conditions {
					if cond.Type == "Stable" && cond.Status == metav1.ConditionTrue && cond.ObservedGeneration == obj.Generation {
						return true, nil
					}
				}
				t.Logf("waiting for Redpanda %q to stabilize (gen=%d)", obj.Name, obj.Generation)
				return false, nil
			})
			require.NoError(t, err)
		case *corev1.Secret, *corev1.ConfigMap, *corev1.ServiceAccount,
			*rbacv1.ClusterRole, *rbacv1.Role, *rbacv1.RoleBinding, *rbacv1.ClusterRoleBinding:
			// no wait needed
		default:
			t.Fatalf("unhandled object %T in applyAndWait", obj)
		}
	}
}
