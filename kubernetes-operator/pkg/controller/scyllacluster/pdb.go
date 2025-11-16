package scyllacluster

import (
	"context"
	"fmt"

	scyllav1 "scylla-operator/pkg/apis/scylla/v1"

	policyv1 "k8s.io/api/policy/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

// PodDisruptionBudgetManager manages PDB for ScyllaDB clusters
type PodDisruptionBudgetManager struct {
	client client.Client
	scheme *runtime.Scheme
}

// NewPodDisruptionBudgetManager creates a new PDB manager
func NewPodDisruptionBudgetManager(client client.Client, scheme *runtime.Scheme) *PodDisruptionBudgetManager {
	return &PodDisruptionBudgetManager{
		client: client,
		scheme: scheme,
	}
}

// ReconcilePodDisruptionBudget creates or updates the PDB for a cluster
func (m *PodDisruptionBudgetManager) ReconcilePodDisruptionBudget(
	ctx context.Context,
	cluster *scyllav1.ScyllaCluster) error {

	logger := log.FromContext(ctx).WithValues(
		"cluster", cluster.Name,
		"namespace", cluster.Namespace)

	logger.Info("Reconciling PodDisruptionBudget")

	pdb := &policyv1.PodDisruptionBudget{
		ObjectMeta: metav1.ObjectMeta{
			Name:      cluster.Name + "-pdb",
			Namespace: cluster.Namespace,
		},
	}

	_, err := controllerutil.CreateOrUpdate(ctx, m.client, pdb, func() error {
		// Set cluster as owner
		if err := controllerutil.SetControllerReference(cluster, pdb, m.scheme); err != nil {
			return fmt.Errorf("failed to set controller reference: %w", err)
		}

		// Calculate safe disruption budget
		budget := m.calculateDisruptionBudget(cluster)

		// Build PDB spec
		pdb.Spec = policyv1.PodDisruptionBudgetSpec{
			Selector: &metav1.LabelSelector{
				MatchLabels: map[string]string{
					"app.kubernetes.io/name": "scylla",
					"scylla/cluster":         cluster.Name,
				},
			},
		}

		// Use user-specified budget if provided, otherwise use calculated
		if cluster.Spec.PodDisruptionBudget != nil {
			if cluster.Spec.PodDisruptionBudget.MaxUnavailable != nil {
				pdb.Spec.MaxUnavailable = cluster.Spec.PodDisruptionBudget.MaxUnavailable
			} else if cluster.Spec.PodDisruptionBudget.MinAvailable != nil {
				pdb.Spec.MinAvailable = cluster.Spec.PodDisruptionBudget.MinAvailable
			} else {
				pdb.Spec.MaxUnavailable = &budget
			}
		} else {
			pdb.Spec.MaxUnavailable = &budget
		}

		return nil
	})

	if err != nil {
		return fmt.Errorf("failed to reconcile PDB: %w", err)
	}

	logger.Info("PodDisruptionBudget reconciled successfully",
		"max_unavailable", pdb.Spec.MaxUnavailable,
		"min_available", pdb.Spec.MinAvailable)

	return nil
}

// calculateDisruptionBudget calculates a safe disruption budget based on cluster configuration
func (m *PodDisruptionBudgetManager) calculateDisruptionBudget(
	cluster *scyllav1.ScyllaCluster) intstr.IntOrString {

	// Get total replicas
	var totalReplicas int32
	for _, rack := range cluster.Spec.Datacenter.Racks {
		totalReplicas += rack.Members
	}

	// Get replication factor (default to 3 if not specified)
	rf := cluster.Spec.ReplicationFactor
	if rf == 0 {
		rf = 3
	}

	// Rules:
	// 1. Never allow disruption that breaks quorum
	// 2. For RF=3, allow max 1 disruption
	// 3. For RF=5, allow max 2 disruptions
	// 4. Scale proportionally for larger RF

	// Quorum formula: (RF / 2) + 1 must be available
	// So max disruptions = RF - quorum = RF - ((RF / 2) + 1)
	maxDisruption := (rf - 1) / 2 // This is the quorum formula

	// Be conservative: allow one less than quorum loss for safety
	if maxDisruption > 1 {
		maxDisruption--
	}

	// Never allow more disruptions than we have replicas - 2
	// (always keep at least 2 nodes running)
	if int32(maxDisruption) >= totalReplicas-1 {
		maxDisruption = int(totalReplicas - 2)
	}

	// Minimum of 1
	if maxDisruption < 1 {
		maxDisruption = 1
	}

	return intstr.FromInt(maxDisruption)
}

// AdjustBudgetForUpgrade adjusts the PDB during upgrade operations
// During upgrades, we want to be more restrictive
func (m *PodDisruptionBudgetManager) AdjustBudgetForUpgrade(
	ctx context.Context,
	cluster *scyllav1.ScyllaCluster,
	upgrading bool) error {

	logger := log.FromContext(ctx).WithValues(
		"cluster", cluster.Name,
		"upgrading", upgrading)

	pdbName := cluster.Name + "-pdb"
	pdb := &policyv1.PodDisruptionBudget{}

	key := client.ObjectKey{
		Name:      pdbName,
		Namespace: cluster.Namespace,
	}

	if err := m.client.Get(ctx, key, pdb); err != nil {
		return fmt.Errorf("failed to get PDB: %w", err)
	}

	if upgrading {
		// During upgrade: only allow 1 pod to be unavailable at a time
		logger.Info("Adjusting PDB for upgrade - restricting to 1 unavailable")
		pdb.Spec.MaxUnavailable = &intstr.IntOrString{
			Type:   intstr.Int,
			IntVal: 1,
		}
	} else {
		// After upgrade: restore normal budget
		logger.Info("Restoring normal PDB after upgrade")
		budget := m.calculateDisruptionBudget(cluster)
		pdb.Spec.MaxUnavailable = &budget
	}

	if err := m.client.Update(ctx, pdb); err != nil {
		return fmt.Errorf("failed to update PDB: %w", err)
	}

	return nil
}

// ValidateClusterHealth checks if cluster is healthy before allowing disruptions
func (m *PodDisruptionBudgetManager) ValidateClusterHealth(
	ctx context.Context,
	cluster *scyllav1.ScyllaCluster) (bool, error) {

	logger := log.FromContext(ctx)

	// Check if all replicas are ready
	var totalReplicas int32
	for _, rack := range cluster.Spec.Datacenter.Racks {
		totalReplicas += rack.Members
	}

	if cluster.Status.ReadyReplicas < totalReplicas {
		logger.Info("Cluster not fully healthy",
			"ready", cluster.Status.ReadyReplicas,
			"total", totalReplicas)
		return false, nil
	}

	// Check conditions for any error states
	for _, condition := range cluster.Status.Conditions {
		if condition.Type == "Ready" && condition.Status != metav1.ConditionTrue {
			logger.Info("Cluster not ready", "condition", condition)
			return false, nil
		}
	}

	return true, nil
}

// DeletePodDisruptionBudget removes the PDB for a cluster
func (m *PodDisruptionBudgetManager) DeletePodDisruptionBudget(
	ctx context.Context,
	cluster *scyllav1.ScyllaCluster) error {

	logger := log.FromContext(ctx).WithValues(
		"cluster", cluster.Name,
		"namespace", cluster.Namespace)

	pdb := &policyv1.PodDisruptionBudget{
		ObjectMeta: metav1.ObjectMeta{
			Name:      cluster.Name + "-pdb",
			Namespace: cluster.Namespace,
		},
	}

	if err := m.client.Delete(ctx, pdb); err != nil {
		if client.IgnoreNotFound(err) == nil {
			logger.Info("PDB already deleted")
			return nil
		}
		return fmt.Errorf("failed to delete PDB: %w", err)
	}

	logger.Info("PodDisruptionBudget deleted successfully")
	return nil
}
