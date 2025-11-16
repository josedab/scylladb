package scyllacluster

import (
	"context"
	"fmt"
	"time"

	scyllav1 "scylla-operator/pkg/apis/scylla/v1"
	"scylla-operator/pkg/client"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

// SpotInstanceHandler handles spot instance termination notices
type SpotInstanceHandler struct {
	k8sClient    k8sclient.Client
	scyllaClient *client.ScyllaClient
	rebalancer   *TabletRebalancer
}

// NewSpotInstanceHandler creates a new spot instance handler
func NewSpotInstanceHandler(
	k8sClient k8sclient.Client,
	scyllaClient *client.ScyllaClient,
	rebalancer *TabletRebalancer) *SpotInstanceHandler {

	return &SpotInstanceHandler{
		k8sClient:    k8sClient,
		scyllaClient: scyllaClient,
		rebalancer:   rebalancer,
	}
}

// HandleTerminationNotice is called when spot termination notice is received
func (h *SpotInstanceHandler) HandleTerminationNotice(
	ctx context.Context,
	nodeName string,
	terminationTime time.Time) error {

	logger := log.FromContext(ctx).WithValues("node", nodeName)

	// Time until termination (usually 2 minutes for spot instances)
	timeRemaining := time.Until(terminationTime)

	logger.Info("Spot instance termination notice received",
		"time_remaining", timeRemaining,
		"termination_time", terminationTime)

	if timeRemaining < 30*time.Second {
		return fmt.Errorf("insufficient time to drain node safely: only %v remaining", timeRemaining)
	}

	// Find ScyllaDB pod on this node
	pod, err := h.findScyllaPodOnNode(ctx, nodeName)
	if err != nil {
		return fmt.Errorf("failed to find ScyllaDB pod on node: %w", err)
	}

	if pod == nil {
		logger.Info("No ScyllaDB pod found on terminating node")
		return nil
	}

	cluster, err := h.getClusterForPod(ctx, pod)
	if err != nil {
		return fmt.Errorf("failed to get cluster for pod: %w", err)
	}

	// Initiate graceful decommission
	return h.gracefulDecommission(ctx, cluster, pod, timeRemaining)
}

// findScyllaPodOnNode finds a ScyllaDB pod running on the specified node
func (h *SpotInstanceHandler) findScyllaPodOnNode(
	ctx context.Context,
	nodeName string) (*corev1.Pod, error) {

	pods := &corev1.PodList{}
	err := h.k8sClient.List(ctx, pods,
		k8sclient.MatchingLabels{"app.kubernetes.io/name": "scylla"},
		k8sclient.MatchingFields{"spec.nodeName": nodeName})

	if err != nil {
		return nil, err
	}

	if len(pods.Items) == 0 {
		return nil, nil
	}

	return &pods.Items[0], nil
}

// getClusterForPod retrieves the ScyllaCluster resource for a pod
func (h *SpotInstanceHandler) getClusterForPod(
	ctx context.Context,
	pod *corev1.Pod) (*scyllav1.ScyllaCluster, error) {

	clusterName, ok := pod.Labels["scylla/cluster"]
	if !ok {
		return nil, fmt.Errorf("pod missing scylla/cluster label")
	}

	cluster := &scyllav1.ScyllaCluster{}
	key := k8sclient.ObjectKey{
		Name:      clusterName,
		Namespace: pod.Namespace,
	}

	if err := h.k8sClient.Get(ctx, key, cluster); err != nil {
		return nil, err
	}

	return cluster, nil
}

// gracefulDecommission performs a graceful decommission of a node
func (h *SpotInstanceHandler) gracefulDecommission(
	ctx context.Context,
	cluster *scyllav1.ScyllaCluster,
	pod *corev1.Pod,
	timeRemaining time.Duration) error {

	logger := log.FromContext(ctx).WithValues(
		"cluster", cluster.Name,
		"pod", pod.Name,
		"time_remaining", timeRemaining)

	logger.Info("Starting graceful decommission of node")

	// 1. Mark node as draining (prevents new operations)
	logger.Info("Draining node to prevent new operations")
	if err := h.scyllaClient.DrainNode(ctx, pod.Status.PodIP); err != nil {
		return fmt.Errorf("failed to drain node: %w", err)
	}

	// 2. If tablets enabled: migrate tablets off this node
	if cluster.Spec.Features != nil && cluster.Spec.Features.Tablets {
		logger.Info("Migrating tablets off terminating node")

		if err := h.migrateTabletsOffNode(ctx, cluster, pod); err != nil {
			// If migration fails, fall back to standard decommission
			logger.Error(err, "Tablet migration failed, falling back to standard decommission")
		} else {
			logger.Info("Tablets migrated successfully")
		}
	}

	// 3. Decommission node (streams data to other replicas)
	logger.Info("Starting node decommission")

	decommissionCtx, cancel := context.WithTimeout(
		ctx, timeRemaining-30*time.Second) // Leave 30s buffer
	defer cancel()

	if err := h.scyllaClient.DecommissionNode(decommissionCtx, pod.Status.PodIP); err != nil {
		return fmt.Errorf("decommission failed: %w", err)
	}

	logger.Info("Node decommissioned successfully")

	// 4. Delete pod (will be replaced by StatefulSet controller or cluster autoscaler)
	logger.Info("Deleting pod")
	if err := h.k8sClient.Delete(ctx, pod); err != nil {
		return fmt.Errorf("failed to delete pod: %w", err)
	}

	// 5. Add event to cluster
	h.recordEvent(ctx, cluster, "SpotTermination",
		fmt.Sprintf("Successfully handled spot termination for node %s", pod.Spec.NodeName))

	return nil
}

// migrateTabletsOffNode migrates all tablets from a node before termination
func (h *SpotInstanceHandler) migrateTabletsOffNode(
	ctx context.Context,
	cluster *scyllav1.ScyllaCluster,
	pod *corev1.Pod) error {

	logger := log.FromContext(ctx)

	// Get tablets on this node
	tablets, err := h.scyllaClient.GetTabletsForNode(ctx, pod.Status.PodIP)
	if err != nil {
		return fmt.Errorf("failed to get tablets for node: %w", err)
	}

	if len(tablets) == 0 {
		logger.Info("No tablets to migrate")
		return nil
	}

	logger.Info("Migrating tablets", "count", len(tablets))

	// Get other healthy nodes in the cluster
	healthyNodes, err := h.scyllaClient.GetHealthyNodes(ctx, cluster.Name, cluster.Namespace)
	if err != nil {
		return fmt.Errorf("failed to get healthy nodes: %w", err)
	}

	if len(healthyNodes) == 0 {
		return fmt.Errorf("no healthy nodes available for tablet migration")
	}

	// Distribute tablets evenly across healthy nodes
	targetNodeIndex := 0
	for _, tablet := range tablets {
		targetNode := healthyNodes[targetNodeIndex]

		logger.Info("Migrating tablet",
			"tablet_id", tablet.ID,
			"from", pod.Status.PodIP,
			"to", targetNode.IP)

		if err := h.scyllaClient.MigrateTablet(ctx, tablet.ID, pod.Status.PodIP, targetNode.IP); err != nil {
			return fmt.Errorf("failed to migrate tablet %s: %w", tablet.ID, err)
		}

		// Round-robin to next node
		targetNodeIndex = (targetNodeIndex + 1) % len(healthyNodes)
	}

	return nil
}

// recordEvent records an event on the cluster resource
func (h *SpotInstanceHandler) recordEvent(
	ctx context.Context,
	cluster *scyllav1.ScyllaCluster,
	reason string,
	message string) {

	// In a real implementation, would use an EventRecorder
	// For now, just log
	logger := log.FromContext(ctx)
	logger.Info("Event recorded",
		"reason", reason,
		"message", message)
}

// MonitorSpotTerminationNotices watches for spot instance termination notices
// This should be run as a background goroutine
func (h *SpotInstanceHandler) MonitorSpotTerminationNotices(ctx context.Context) {
	logger := log.FromContext(ctx)
	logger.Info("Starting spot termination notice monitor")

	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			logger.Info("Stopping spot termination notice monitor")
			return

		case <-ticker.C:
			// Check for termination notices
			// This would typically query the cloud provider metadata service
			// For AWS: http://169.254.169.254/latest/meta-data/spot/termination-time
			// For GCP: http://metadata.google.internal/computeMetadata/v1/instance/preempted
			// For Azure: http://169.254.169.254/metadata/scheduledevents

			h.checkTerminationNotices(ctx)
		}
	}
}

// checkTerminationNotices checks for termination notices from cloud providers
func (h *SpotInstanceHandler) checkTerminationNotices(ctx context.Context) {
	// Implementation would query cloud provider metadata service
	// This is a placeholder showing the structure

	logger := log.FromContext(ctx)

	// For AWS EC2 spot instances
	// resp, err := http.Get("http://169.254.169.254/latest/meta-data/spot/termination-time")
	// if err == nil && resp.StatusCode == 200 {
	//     // Parse termination time
	//     // Call HandleTerminationNotice
	// }

	logger.V(1).Info("Checked for termination notices")
}
