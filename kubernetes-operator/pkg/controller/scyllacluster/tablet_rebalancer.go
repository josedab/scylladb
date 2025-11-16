package scyllacluster

import (
	"context"
	"fmt"
	"time"

	scyllav1 "scylla-operator/pkg/apis/scylla/v1"
	"scylla-operator/pkg/client"

	k8sclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

// ScaleDirection indicates the direction of a scaling operation
type ScaleDirection string

const (
	ScaleUp   ScaleDirection = "up"
	ScaleDown ScaleDirection = "down"
)

// TabletRebalancer manages tablet rebalancing operations
type TabletRebalancer struct {
	scyllaClient *client.ScyllaClient
	k8sClient    k8sclient.Client
}

// NewTabletRebalancer creates a new tablet rebalancer
func NewTabletRebalancer(scyllaClient *client.ScyllaClient, k8sClient k8sclient.Client) *TabletRebalancer {
	return &TabletRebalancer{
		scyllaClient: scyllaClient,
		k8sClient:    k8sClient,
	}
}

// RebalanceAfterScaleEvent triggers rebalancing after a scale up/down event
func (r *TabletRebalancer) RebalanceAfterScaleEvent(
	ctx context.Context,
	cluster *scyllav1.ScyllaCluster,
	scaleDirection ScaleDirection) error {

	logger := log.FromContext(ctx).WithValues(
		"cluster", cluster.Name,
		"namespace", cluster.Namespace,
		"direction", scaleDirection,
	)

	logger.Info("Starting tablet rebalancing after scale event")

	// Get current tablet distribution
	tablets, err := r.scyllaClient.GetTabletDistribution(ctx, cluster.Name, cluster.Namespace)
	if err != nil {
		return fmt.Errorf("failed to get tablet distribution: %w", err)
	}

	// Calculate optimal distribution
	plan := r.calculateRebalancePlan(tablets, scaleDirection)

	if len(plan.Migrations) == 0 {
		logger.Info("No rebalancing needed - cluster is balanced")
		return nil
	}

	logger.Info("Executing tablet rebalancing",
		"migrations", len(plan.Migrations),
		"estimated_duration", plan.EstimatedDuration)

	// Update cluster status
	if err := r.updateRebalanceStatus(ctx, cluster, plan); err != nil {
		logger.Error(err, "Failed to update rebalance status")
	}

	// Execute migrations with rate limiting
	if err := r.executeMigrations(ctx, cluster, plan); err != nil {
		return fmt.Errorf("tablet migration failed: %w", err)
	}

	logger.Info("Tablet rebalancing completed successfully")
	return nil
}

// calculateRebalancePlan calculates the optimal tablet distribution
func (r *TabletRebalancer) calculateRebalancePlan(
	currentDist *client.TabletDistribution,
	scaleDir ScaleDirection) *RebalancePlan {

	plan := &RebalancePlan{
		Migrations: []TabletMigration{},
	}

	// Calculate target load per node
	totalTablets := currentDist.TotalTabletCount()
	nodeCount := len(currentDist.Nodes)

	if nodeCount == 0 {
		return plan
	}

	targetPerNode := totalTablets / nodeCount
	tolerance := targetPerNode / 10 // 10% variance allowed

	// Identify overloaded and underloaded nodes
	overloaded := []NodeLoad{}
	underloaded := []NodeLoad{}

	for _, node := range currentDist.Nodes {
		load := node.TabletCount()

		if load > targetPerNode+tolerance {
			overloaded = append(overloaded, NodeLoad{
				Node:   node,
				Excess: load - targetPerNode,
			})
		} else if load < targetPerNode-tolerance {
			underloaded = append(underloaded, NodeLoad{
				Node:    node,
				Deficit: targetPerNode - load,
			})
		}
	}

	// Create migration plan: move tablets from overloaded to underloaded
	for len(overloaded) > 0 && len(underloaded) > 0 {
		source := &overloaded[0]
		dest := &underloaded[0]

		// Select tablet to migrate (prefer smaller tablets for speed)
		tablet := r.selectTabletForMigration(source.Node)

		plan.Migrations = append(plan.Migrations, TabletMigration{
			TabletID:  tablet.ID,
			From:      source.Node.HostID,
			To:        dest.Node.HostID,
			SizeBytes: tablet.SizeBytes,
		})

		source.Excess--
		dest.Deficit--

		if source.Excess == 0 {
			overloaded = overloaded[1:]
		}
		if dest.Deficit == 0 {
			underloaded = underloaded[1:]
		}
	}

	// Estimate duration based on tablet sizes and network bandwidth
	plan.EstimatedDuration = r.estimateMigrationDuration(plan.Migrations)

	return plan
}

// selectTabletForMigration chooses the best tablet to migrate from a node
func (r *TabletRebalancer) selectTabletForMigration(node client.NodeInfo) client.TabletInfo {
	tablets := node.Tablets

	// Prefer smaller tablets for faster migration
	// In a real implementation, would sort and select smallest
	if len(tablets) > 0 {
		return tablets[0]
	}

	return client.TabletInfo{}
}

// estimateMigrationDuration estimates how long migrations will take
func (r *TabletRebalancer) estimateMigrationDuration(migrations []TabletMigration) time.Duration {
	// Assume network bandwidth of 1 GB/s
	const bandwidthBytesPerSec = 1024 * 1024 * 1024

	var totalBytes int64
	for _, migration := range migrations {
		totalBytes += migration.SizeBytes
	}

	// Add 20% overhead for safety
	seconds := (totalBytes / bandwidthBytesPerSec) * 120 / 100

	return time.Duration(seconds) * time.Second
}

// executeMigrations executes the migration plan with rate limiting
func (r *TabletRebalancer) executeMigrations(
	ctx context.Context,
	cluster *scyllav1.ScyllaCluster,
	plan *RebalancePlan) error {

	logger := log.FromContext(ctx)

	// Execute migrations with concurrency limit (max 2 at a time)
	const maxConcurrent = 2
	semaphore := make(chan struct{}, maxConcurrent)

	completed := 0
	total := len(plan.Migrations)

	for _, migration := range plan.Migrations {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case semaphore <- struct{}{}:
		}

		go func(m TabletMigration) {
			defer func() { <-semaphore }()

			logger.Info("Migrating tablet",
				"tablet_id", m.TabletID,
				"from", m.From,
				"to", m.To,
				"size_mb", m.SizeBytes/(1024*1024))

			if err := r.scyllaClient.MigrateTablet(ctx, m.TabletID, m.From, m.To); err != nil {
				logger.Error(err, "Failed to migrate tablet", "tablet_id", m.TabletID)
				return
			}

			completed++
			logger.Info("Tablet migrated successfully",
				"tablet_id", m.TabletID,
				"progress", fmt.Sprintf("%d/%d", completed, total))

			// Update cluster status
			r.updateMigrationProgress(ctx, cluster, completed, total)
		}(migration)
	}

	// Wait for all migrations to complete
	for i := 0; i < cap(semaphore); i++ {
		semaphore <- struct{}{}
	}

	return nil
}

// updateRebalanceStatus updates the cluster's rebalance status
func (r *TabletRebalancer) updateRebalanceStatus(
	ctx context.Context,
	cluster *scyllav1.ScyllaCluster,
	plan *RebalancePlan) error {

	cluster.Status.RebalanceStatus = &scyllav1.RebalanceStatus{
		State:               "InProgress",
		TotalMigrations:     len(plan.Migrations),
		CompletedMigrations: 0,
		EstimatedDuration:   plan.EstimatedDuration.String(),
	}

	return r.k8sClient.Status().Update(ctx, cluster)
}

// updateMigrationProgress updates migration progress
func (r *TabletRebalancer) updateMigrationProgress(
	ctx context.Context,
	cluster *scyllav1.ScyllaCluster,
	completed int,
	total int) {

	// Get latest cluster state
	key := k8sclient.ObjectKeyFromObject(cluster)
	if err := r.k8sClient.Get(ctx, key, cluster); err != nil {
		return
	}

	if cluster.Status.RebalanceStatus == nil {
		return
	}

	cluster.Status.RebalanceStatus.CompletedMigrations = completed

	if completed == total {
		cluster.Status.RebalanceStatus.State = "Completed"
	}

	_ = r.k8sClient.Status().Update(ctx, cluster)
}

// RebalancePlan represents a tablet rebalancing plan
type RebalancePlan struct {
	Migrations        []TabletMigration
	EstimatedDuration time.Duration
}

// TabletMigration represents a single tablet migration
type TabletMigration struct {
	TabletID  string
	From      string
	To        string
	SizeBytes int64
}

// NodeLoad represents load information for a node
type NodeLoad struct {
	Node    client.NodeInfo
	Excess  int // Tablets above target
	Deficit int // Tablets below target
}
