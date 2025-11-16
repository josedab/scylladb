package scyllacluster

import (
	"context"
	"fmt"
	"time"

	scyllav1 "scylla-operator/pkg/apis/scylla/v1"
	"scylla-operator/pkg/client"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	k8sclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

// ScyllaClusterReconciler reconciles a ScyllaCluster object
type ScyllaClusterReconciler struct {
	k8sclient.Client
	Scheme *runtime.Scheme

	// Components
	scyllaClient    *client.ScyllaClient
	metricsProvider *ScyllaMetricsProvider
	rebalancer      *TabletRebalancer
	spotHandler     *SpotInstanceHandler
	pdbManager      *PodDisruptionBudgetManager
	upgradeCoordinator *UpgradeCoordinator
}

// NewScyllaClusterReconciler creates a new reconciler with all components
func NewScyllaClusterReconciler(
	client k8sclient.Client,
	scheme *runtime.Scheme) *ScyllaClusterReconciler {

	scyllaClient := client.NewScyllaClient()
	metricsProvider := NewScyllaMetricsProvider(client)
	rebalancer := NewTabletRebalancer(scyllaClient, client)
	pdbManager := NewPodDisruptionBudgetManager(client, scheme)
	upgradeCoordinator := NewUpgradeCoordinator(client, scyllaClient, pdbManager)
	spotHandler := NewSpotInstanceHandler(client, scyllaClient, rebalancer)

	return &ScyllaClusterReconciler{
		Client:             client,
		Scheme:             scheme,
		scyllaClient:       scyllaClient,
		metricsProvider:    metricsProvider,
		rebalancer:         rebalancer,
		spotHandler:        spotHandler,
		pdbManager:         pdbManager,
		upgradeCoordinator: upgradeCoordinator,
	}
}

// +kubebuilder:rbac:groups=scylla.scylladb.com,resources=scyllaclusters,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=scylla.scylladb.com,resources=scyllaclusters/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=scylla.scylladb.com,resources=scyllaclusters/finalizers,verbs=update
// +kubebuilder:rbac:groups=core,resources=pods,verbs=get;list;watch;delete
// +kubebuilder:rbac:groups=core,resources=services,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=policy,resources=poddisruptionbudgets,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=autoscaling,resources=horizontalpodautoscalers,verbs=get;list;watch;create;update;patch;delete

// Reconcile is the main reconciliation loop
func (r *ScyllaClusterReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx).WithValues("scyllacluster", req.NamespacedName)

	logger.Info("Reconciling ScyllaCluster")

	// Fetch the ScyllaCluster instance
	cluster := &scyllav1.ScyllaCluster{}
	if err := r.Get(ctx, req.NamespacedName, cluster); err != nil {
		return ctrl.Result{}, k8sclient.IgnoreNotFound(err)
	}

	// Handle deletion
	if !cluster.DeletionTimestamp.IsZero() {
		return r.reconcileDelete(ctx, cluster)
	}

	// Reconcile components in order
	if err := r.reconcilePodDisruptionBudget(ctx, cluster); err != nil {
		logger.Error(err, "Failed to reconcile PodDisruptionBudget")
		return ctrl.Result{}, err
	}

	if err := r.reconcileAutoscaling(ctx, cluster); err != nil {
		logger.Error(err, "Failed to reconcile autoscaling")
		return ctrl.Result{}, err
	}

	// Check if upgrade is needed
	if cluster.Spec.Version != cluster.Status.Version {
		if err := r.reconcileUpgrade(ctx, cluster); err != nil {
			logger.Error(err, "Failed to reconcile upgrade")
			return ctrl.Result{}, err
		}
	}

	// Check if rebalancing is needed after scale events
	if err := r.reconcileRebalancing(ctx, cluster); err != nil {
		logger.Error(err, "Failed to reconcile rebalancing")
		return ctrl.Result{}, err
	}

	// Update cluster status
	if err := r.updateClusterStatus(ctx, cluster); err != nil {
		logger.Error(err, "Failed to update cluster status")
		return ctrl.Result{}, err
	}

	logger.Info("Reconciliation completed successfully")

	// Requeue after standard interval
	return ctrl.Result{RequeueAfter: 30 * time.Second}, nil
}

// reconcilePodDisruptionBudget ensures PDB is configured correctly
func (r *ScyllaClusterReconciler) reconcilePodDisruptionBudget(
	ctx context.Context,
	cluster *scyllav1.ScyllaCluster) error {

	return r.pdbManager.ReconcilePodDisruptionBudget(ctx, cluster)
}

// reconcileAutoscaling handles HPA configuration
func (r *ScyllaClusterReconciler) reconcileAutoscaling(
	ctx context.Context,
	cluster *scyllav1.ScyllaCluster) error {

	logger := log.FromContext(ctx)

	if cluster.Spec.Autoscaling == nil || !cluster.Spec.Autoscaling.Enabled {
		logger.Info("Autoscaling not enabled, skipping")
		return nil
	}

	// In a real implementation, would create/update HPA resource here
	logger.Info("Autoscaling enabled",
		"min", cluster.Spec.Autoscaling.MinReplicas,
		"max", cluster.Spec.Autoscaling.MaxReplicas)

	return nil
}

// reconcileUpgrade handles version upgrades
func (r *ScyllaClusterReconciler) reconcileUpgrade(
	ctx context.Context,
	cluster *scyllav1.ScyllaCluster) error {

	logger := log.FromContext(ctx)

	// Check if upgrade can proceed
	canUpgrade, reason, err := r.upgradeCoordinator.CanUpgrade(ctx, cluster, cluster.Spec.Version)
	if err != nil {
		return err
	}

	if !canUpgrade {
		logger.Info("Cannot upgrade at this time", "reason", reason)
		return nil
	}

	// Check if auto-approve is enabled
	if cluster.Spec.UpgradePolicy != nil && !cluster.Spec.UpgradePolicy.AutoApprove {
		logger.Info("Upgrade requires manual approval - skipping automatic upgrade")
		// In a real implementation, would wait for user approval via annotation
		return nil
	}

	// Perform rolling upgrade
	logger.Info("Starting automatic upgrade",
		"from", cluster.Status.Version,
		"to", cluster.Spec.Version)

	return r.upgradeCoordinator.PerformRollingUpgrade(ctx, cluster, cluster.Spec.Version)
}

// reconcileRebalancing handles tablet rebalancing after scale events
func (r *ScyllaClusterReconciler) reconcileRebalancing(
	ctx context.Context,
	cluster *scyllav1.ScyllaCluster) error {

	logger := log.FromContext(ctx)

	// Check if tablets are enabled
	if cluster.Spec.Features == nil || !cluster.Spec.Features.Tablets {
		return nil
	}

	// Check if cluster size has changed (scale event)
	var currentSize int32
	for _, rack := range cluster.Spec.Datacenter.Racks {
		currentSize += rack.Members
	}

	if cluster.Status.CurrentReplicas == currentSize {
		// No scale event, skip rebalancing
		return nil
	}

	// Determine scale direction
	var direction ScaleDirection
	if currentSize > cluster.Status.CurrentReplicas {
		direction = ScaleUp
		logger.Info("Scale-up detected, triggering rebalancing")
	} else {
		direction = ScaleDown
		logger.Info("Scale-down detected, triggering rebalancing")
	}

	// Trigger rebalancing
	return r.rebalancer.RebalanceAfterScaleEvent(ctx, cluster, direction)
}

// updateClusterStatus updates the cluster status
func (r *ScyllaClusterReconciler) updateClusterStatus(
	ctx context.Context,
	cluster *scyllav1.ScyllaCluster) error {

	// Get current pod status
	pods, err := r.getClusterPods(ctx, cluster)
	if err != nil {
		return err
	}

	// Count ready pods
	var readyCount int32
	for _, pod := range pods {
		for _, condition := range pod.Status.Conditions {
			if condition.Type == "Ready" && condition.Status == "True" {
				readyCount++
				break
			}
		}
	}

	cluster.Status.ReadyReplicas = readyCount
	cluster.Status.CurrentReplicas = int32(len(pods))

	// Update conditions
	cluster.Status.Conditions = r.buildConditions(cluster, readyCount)

	return r.Status().Update(ctx, cluster)
}

// buildConditions builds status conditions for the cluster
func (r *ScyllaClusterReconciler) buildConditions(
	cluster *scyllav1.ScyllaCluster,
	readyReplicas int32) []metav1.Condition {

	var expectedReplicas int32
	for _, rack := range cluster.Spec.Datacenter.Racks {
		expectedReplicas += rack.Members
	}

	conditions := []metav1.Condition{}

	// Ready condition
	if readyReplicas == expectedReplicas {
		conditions = append(conditions, metav1.Condition{
			Type:               "Ready",
			Status:             metav1.ConditionTrue,
			Reason:             "AllReplicasReady",
			Message:            fmt.Sprintf("All %d replicas are ready", readyReplicas),
			LastTransitionTime: metav1.Now(),
		})
	} else {
		conditions = append(conditions, metav1.Condition{
			Type:               "Ready",
			Status:             metav1.ConditionFalse,
			Reason:             "NotAllReplicasReady",
			Message:            fmt.Sprintf("%d/%d replicas ready", readyReplicas, expectedReplicas),
			LastTransitionTime: metav1.Now(),
		})
	}

	return conditions
}

// reconcileDelete handles cluster deletion
func (r *ScyllaClusterReconciler) reconcileDelete(
	ctx context.Context,
	cluster *scyllav1.ScyllaCluster) (ctrl.Result, error) {

	logger := log.FromContext(ctx)
	logger.Info("Deleting ScyllaCluster")

	// Delete PodDisruptionBudget
	if err := r.pdbManager.DeletePodDisruptionBudget(ctx, cluster); err != nil {
		logger.Error(err, "Failed to delete PDB")
		return ctrl.Result{}, err
	}

	// In a real implementation, would clean up other resources
	// (HPA, Services, etc.)

	return ctrl.Result{}, nil
}

// getClusterPods returns all pods for the cluster
func (r *ScyllaClusterReconciler) getClusterPods(
	ctx context.Context,
	cluster *scyllav1.ScyllaCluster) ([]corev1.Pod, error) {

	pods := &corev1.PodList{}
	err := r.List(ctx, pods,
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

// SetupWithManager sets up the controller with the Manager
func (r *ScyllaClusterReconciler) SetupWithManager(mgr ctrl.Manager) error {
	// Start spot termination monitor in background
	go r.spotHandler.MonitorSpotTerminationNotices(context.Background())

	return ctrl.NewControllerManagedBy(mgr).
		For(&scyllav1.ScyllaCluster{}).
		Complete(r)
}
