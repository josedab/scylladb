package scyllacluster

import (
	"context"
	"fmt"
	"time"

	scyllav1 "scylla-operator/pkg/apis/scylla/v1"
	"scylla-operator/pkg/client"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	k8sclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

// UpgradeCoordinator manages rolling upgrades of ScyllaDB clusters
type UpgradeCoordinator struct {
	k8sClient  k8sclient.Client
	scyllaClient *client.ScyllaClient
	pdbManager *PodDisruptionBudgetManager
}

// NewUpgradeCoordinator creates a new upgrade coordinator
func NewUpgradeCoordinator(
	k8sClient k8sclient.Client,
	scyllaClient *client.ScyllaClient,
	pdbManager *PodDisruptionBudgetManager) *UpgradeCoordinator {

	return &UpgradeCoordinator{
		k8sClient:    k8sClient,
		scyllaClient: scyllaClient,
		pdbManager:   pdbManager,
	}
}

// PerformRollingUpgrade performs a rolling upgrade of the cluster
func (u *UpgradeCoordinator) PerformRollingUpgrade(
	ctx context.Context,
	cluster *scyllav1.ScyllaCluster,
	targetVersion string) error {

	logger := log.FromContext(ctx).WithValues(
		"cluster", cluster.Name,
		"from_version", cluster.Status.Version,
		"to_version", targetVersion)

	logger.Info("Starting rolling upgrade")

	// Update cluster status
	if err := u.updateUpgradeStatus(ctx, cluster, "InProgress", targetVersion); err != nil {
		return fmt.Errorf("failed to update status: %w", err)
	}

	// Adjust PDB to be more restrictive during upgrade
	if err := u.pdbManager.AdjustBudgetForUpgrade(ctx, cluster, true); err != nil {
		logger.Error(err, "Failed to adjust PDB for upgrade, continuing anyway")
	}

	defer func() {
		// Restore normal PDB after upgrade
		if err := u.pdbManager.AdjustBudgetForUpgrade(ctx, cluster, false); err != nil {
			logger.Error(err, "Failed to restore PDB after upgrade")
		}
	}()

	// Get all pods
	pods, err := u.getClusterPods(ctx, cluster)
	if err != nil {
		return fmt.Errorf("failed to get cluster pods: %w", err)
	}

	if len(pods) == 0 {
		return fmt.Errorf("no pods found for cluster")
	}

	// Upgrade one pod at a time
	for i, pod := range pods {
		progress := fmt.Sprintf("%d/%d", i+1, len(pods))

		logger.Info("Upgrading pod",
			"pod", pod.Name,
			"progress", progress)

		// Update status with current pod
		if err := u.updateUpgradeProgress(ctx, cluster, pod.Name, progress); err != nil {
			logger.Error(err, "Failed to update upgrade progress")
		}

		// 1. Wait for cluster to be healthy
		if err := u.waitForHealthyCluster(ctx, cluster); err != nil {
			return fmt.Errorf("cluster not healthy before upgrading pod %s: %w", pod.Name, err)
		}

		// 2. Drain node (for tablets, migrate tablets off)
		if err := u.drainNode(ctx, cluster, &pod); err != nil {
			return fmt.Errorf("failed to drain node %s: %w", pod.Name, err)
		}

		// 3. Delete pod (StatefulSet will recreate with new version)
		if err := u.k8sClient.Delete(ctx, &pod); err != nil {
			return fmt.Errorf("failed to delete pod %s: %w", pod.Name, err)
		}

		// 4. Wait for new pod to be ready
		if err := u.waitForPodReady(ctx, cluster, pod.Name); err != nil {
			return fmt.Errorf("pod %s did not become ready: %w", pod.Name, err)
		}

		// 5. Wait for node to join cluster and become normal
		if err := u.waitForNodeNormal(ctx, cluster, pod.Name); err != nil {
			return fmt.Errorf("node %s did not become normal: %w", pod.Name, err)
		}

		logger.Info("Pod upgraded successfully", "pod", pod.Name)
	}

	// Update status to completed
	if err := u.updateUpgradeStatus(ctx, cluster, "Completed", targetVersion); err != nil {
		return fmt.Errorf("failed to update status: %w", err)
	}

	logger.Info("Rolling upgrade completed successfully")
	return nil
}

// getClusterPods returns all pods for a cluster
func (u *UpgradeCoordinator) getClusterPods(
	ctx context.Context,
	cluster *scyllav1.ScyllaCluster) ([]corev1.Pod, error) {

	pods := &corev1.PodList{}
	err := u.k8sClient.List(ctx, pods,
		k8sclient.InNamespace(cluster.Namespace),
		k8sclient.MatchingLabels{
			"app.kubernetes.io/name": "scylla",
			"scylla/cluster":         cluster.Name,
		})

	if err != nil {
		return nil, err
	}

	return pods.Items, nil
}

// waitForHealthyCluster waits for the cluster to be in a healthy state
func (u *UpgradeCoordinator) waitForHealthyCluster(
	ctx context.Context,
	cluster *scyllav1.ScyllaCluster) error {

	logger := log.FromContext(ctx)
	logger.Info("Waiting for cluster to be healthy")

	return wait.PollUntilContextTimeout(ctx, 10*time.Second, 10*time.Minute, true, func(ctx context.Context) (bool, error) {
		// Get latest cluster state
		key := k8sclient.ObjectKeyFromObject(cluster)
		if err := u.k8sClient.Get(ctx, key, cluster); err != nil {
			return false, err
		}

		// Check if all expected replicas are ready
		var totalReplicas int32
		for _, rack := range cluster.Spec.Datacenter.Racks {
			totalReplicas += rack.Members
		}

		if cluster.Status.ReadyReplicas != totalReplicas {
			logger.V(1).Info("Waiting for all replicas to be ready",
				"ready", cluster.Status.ReadyReplicas,
				"total", totalReplicas)
			return false, nil
		}

		// Check cluster health via ScyllaDB
		healthy, err := u.scyllaClient.IsClusterHealthy(ctx, cluster.Name, cluster.Namespace)
		if err != nil {
			logger.Error(err, "Failed to check cluster health")
			return false, nil
		}

		return healthy, nil
	})
}

// drainNode drains a node before upgrade
func (u *UpgradeCoordinator) drainNode(
	ctx context.Context,
	cluster *scyllav1.ScyllaCluster,
	pod *corev1.Pod) error {

	logger := log.FromContext(ctx).WithValues("pod", pod.Name)
	logger.Info("Draining node")

	// If tablets are enabled, migrate them off
	if cluster.Spec.Features != nil && cluster.Spec.Features.Tablets {
		logger.Info("Migrating tablets off node before upgrade")

		tablets, err := u.scyllaClient.GetTabletsForNode(ctx, pod.Status.PodIP)
		if err != nil {
			return fmt.Errorf("failed to get tablets: %w", err)
		}

		if len(tablets) > 0 {
			// Get healthy nodes to migrate to
			healthyNodes, err := u.scyllaClient.GetHealthyNodes(ctx, cluster.Name, cluster.Namespace)
			if err != nil {
				return fmt.Errorf("failed to get healthy nodes: %w", err)
			}

			// Migrate tablets
			for i, tablet := range tablets {
				targetNode := healthyNodes[i%len(healthyNodes)]
				if err := u.scyllaClient.MigrateTablet(ctx, tablet.ID, pod.Status.PodIP, targetNode.IP); err != nil {
					return fmt.Errorf("failed to migrate tablet: %w", err)
				}
			}

			logger.Info("Tablets migrated successfully", "count", len(tablets))
		}
	}

	// Drain node via nodetool
	if err := u.scyllaClient.DrainNode(ctx, pod.Status.PodIP); err != nil {
		return fmt.Errorf("failed to drain node: %w", err)
	}

	logger.Info("Node drained successfully")
	return nil
}

// waitForPodReady waits for a pod to become ready after recreation
func (u *UpgradeCoordinator) waitForPodReady(
	ctx context.Context,
	cluster *scyllav1.ScyllaCluster,
	podName string) error {

	logger := log.FromContext(ctx).WithValues("pod", podName)
	logger.Info("Waiting for pod to be ready")

	return wait.PollUntilContextTimeout(ctx, 5*time.Second, 10*time.Minute, true, func(ctx context.Context) (bool, error) {
		pod := &corev1.Pod{}
		key := k8sclient.ObjectKey{
			Name:      podName,
			Namespace: cluster.Namespace,
		}

		if err := u.k8sClient.Get(ctx, key, pod); err != nil {
			logger.V(1).Info("Pod not found yet")
			return false, nil
		}

		// Check if pod is ready
		for _, condition := range pod.Status.Conditions {
			if condition.Type == corev1.PodReady {
				if condition.Status == corev1.ConditionTrue {
					logger.Info("Pod is ready")
					return true, nil
				}
			}
		}

		logger.V(1).Info("Pod not ready yet", "phase", pod.Status.Phase)
		return false, nil
	})
}

// waitForNodeNormal waits for a ScyllaDB node to join the cluster
func (u *UpgradeCoordinator) waitForNodeNormal(
	ctx context.Context,
	cluster *scyllav1.ScyllaCluster,
	podName string) error {

	logger := log.FromContext(ctx).WithValues("pod", podName)
	logger.Info("Waiting for node to join cluster")

	return wait.PollUntilContextTimeout(ctx, 10*time.Second, 15*time.Minute, true, func(ctx context.Context) (bool, error) {
		// Get pod IP
		pod := &corev1.Pod{}
		key := k8sclient.ObjectKey{
			Name:      podName,
			Namespace: cluster.Namespace,
		}

		if err := u.k8sClient.Get(ctx, key, pod); err != nil {
			return false, nil
		}

		if pod.Status.PodIP == "" {
			return false, nil
		}

		// Check node status via ScyllaDB
		status, err := u.scyllaClient.GetNodeStatus(ctx, pod.Status.PodIP)
		if err != nil {
			logger.V(1).Info("Failed to get node status", "error", err)
			return false, nil
		}

		if status == "UN" { // Up Normal
			logger.Info("Node joined cluster successfully")
			return true, nil
		}

		logger.V(1).Info("Node not normal yet", "status", status)
		return false, nil
	})
}

// updateUpgradeStatus updates the upgrade status in the cluster
func (u *UpgradeCoordinator) updateUpgradeStatus(
	ctx context.Context,
	cluster *scyllav1.ScyllaCluster,
	state string,
	targetVersion string) error {

	key := k8sclient.ObjectKeyFromObject(cluster)
	if err := u.k8sClient.Get(ctx, key, cluster); err != nil {
		return err
	}

	cluster.Status.UpgradeStatus = &scyllav1.UpgradeStatus{
		State:       state,
		FromVersion: cluster.Status.Version,
		ToVersion:   targetVersion,
	}

	if state == "Completed" {
		cluster.Status.Version = targetVersion
	}

	return u.k8sClient.Status().Update(ctx, cluster)
}

// updateUpgradeProgress updates the current upgrade progress
func (u *UpgradeCoordinator) updateUpgradeProgress(
	ctx context.Context,
	cluster *scyllav1.ScyllaCluster,
	currentPod string,
	progress string) error {

	key := k8sclient.ObjectKeyFromObject(cluster)
	if err := u.k8sClient.Get(ctx, key, cluster); err != nil {
		return err
	}

	if cluster.Status.UpgradeStatus != nil {
		cluster.Status.UpgradeStatus.CurrentPod = currentPod
		cluster.Status.UpgradeStatus.Progress = progress
	}

	return u.k8sClient.Status().Update(ctx, cluster)
}

// CanUpgrade checks if an upgrade can be performed
func (u *UpgradeCoordinator) CanUpgrade(
	ctx context.Context,
	cluster *scyllav1.ScyllaCluster,
	targetVersion string) (bool, string, error) {

	// Check if cluster is healthy
	healthy, err := u.scyllaClient.IsClusterHealthy(ctx, cluster.Name, cluster.Namespace)
	if err != nil {
		return false, "Failed to check cluster health", err
	}

	if !healthy {
		return false, "Cluster is not healthy", nil
	}

	// Check if an upgrade is already in progress
	if cluster.Status.UpgradeStatus != nil &&
		cluster.Status.UpgradeStatus.State == "InProgress" {
		return false, "Upgrade already in progress", nil
	}

	// Check version compatibility
	// In a real implementation, would validate version upgrade path
	if cluster.Status.Version == targetVersion {
		return false, "Already at target version", nil
	}

	return true, "", nil
}
