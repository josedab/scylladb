# RFC 0002: Kubernetes-Native Operator Enhancements

**Status**: Proposed
**Priority**: High
**Complexity**: Medium
**Estimated Timeline**: 6-8 months

## Summary

Enhance the ScyllaDB Kubernetes Operator with advanced automation capabilities including HPA integration, automated tablet rebalancing on scale events, intelligent pod disruption budgets, spot instance support, and comprehensive observability integration for cloud-native deployments.

## Motivation

### Current State

ScyllaDB's Kubernetes deployment faces operational challenges:

1. **Manual Scaling**: Cluster scaling requires manual intervention and coordination
2. **Resource Inefficiency**: No auto-scaling based on actual load patterns
3. **Disruption Risk**: Upgrades and maintenance can cause availability issues
4. **Cost Optimization**: Limited support for cost-saving strategies (spot instances, right-sizing)
5. **Observability Gaps**: Kubernetes-native monitoring not fully integrated

### Problems This Solves

**Scenario 1: Black Friday Traffic Spike**
```
Current approach:
1. Monitor metrics manually
2. Decide to scale up (human decision)
3. Add nodes via kubectl/API
4. Wait for bootstrap (30-60 minutes)
5. Manually rebalance tablets
6. After event: manually scale down

With operator enhancements:
1. HPA detects load increase
2. Operator automatically adds nodes
3. Tablet auto-rebalancing triggered
4. Cluster ready in 10-15 minutes
5. Auto-scale down after traffic normalizes
6. Cost savings: 40-60%
```

**Scenario 2: Spot Instance Interruption**
```
Current: Node termination → data loss risk, manual recovery

With operator:
1. Spot termination notice received (2 min warning)
2. Operator drains node gracefully
3. Tablets migrated to other nodes
4. New spot instance provisioned
5. Zero data loss, minimal impact
```

## Detailed Design

### Architecture Overview

```
┌─────────────────────────────────────────────────────────────────┐
│            ScyllaDB Kubernetes Operator (Enhanced)               │
├─────────────────────────────────────────────────────────────────┤
│                                                                   │
│  ┌─────────────────┐    ┌──────────────────┐                   │
│  │  ScyllaCluster  │───▶│  Reconciliation  │                   │
│  │  CRD (Custom    │    │  Controller      │                   │
│  │  Resource)      │    │                  │                   │
│  └─────────────────┘    └────────┬─────────┘                   │
│                                   │                              │
│  ┌────────────────────────────────▼──────────────────────────┐  │
│  │              Operator Components                          │  │
│  ├───────────────────────────────────────────────────────────┤  │
│  │ • HPA Integration Module                                  │  │
│  │ • Tablet Rebalancer                                       │  │
│  │ • Pod Disruption Budget Manager                           │  │
│  │ • Spot Instance Handler                                   │  │
│  │ • Observability Exporter                                  │  │
│  │ • Upgrade Coordinator                                     │  │
│  └───────────────────────────────────────────────────────────┘  │
│                                                                   │
│  Interacts with:                                                 │
│  • Kubernetes API Server                                         │
│  • ScyllaDB Cluster (via CQL/REST API)                          │
│  • Prometheus/Metrics Server                                     │
│  • Node Termination Handlers                                     │
└─────────────────────────────────────────────────────────────────┘
```

### 1. Horizontal Pod Autoscaler (HPA) Integration

#### Custom Metrics API

**ScyllaDB-specific metrics for HPA**:
```go
// pkg/controller/scyllacluster/metrics.go
package scyllacluster

import (
    "k8s.io/metrics/pkg/apis/custom_metrics"
    "k8s.io/metrics/pkg/apis/external_metrics"
)

// ScyllaMetricsProvider implements custom metrics for HPA
type ScyllaMetricsProvider struct {
    scyllaClient *ScyllaClient
}

// GetScyllaMetric retrieves metric from ScyllaDB metrics endpoint
func (m *ScyllaMetricsProvider) GetScyllaMetric(
    namespace string,
    clusterName string,
    metricName string) (*resource.Quantity, error) {
    
    // Query ScyllaDB metrics endpoint: http://scylla-node:9180/metrics
    
    switch metricName {
    case "scylla_database_total_reads":
        return m.getReadThroughput(namespace, clusterName)
    
    case "scylla_database_total_writes":
        return m.getWriteThroughput(namespace, clusterName)
    
    case "scylla_storage_proxy_coordinator_read_latency_p99":
        return m.getP99ReadLatency(namespace, clusterName)
    
    case "scylla_cache_hit_rate":
        return m.getCacheHitRate(namespace, clusterName)
    
    case "scylla_compaction_manager_pending_tasks":
        return m.getCompactionBacklog(namespace, clusterName)
    
    default:
        return nil, fmt.Errorf("unknown metric: %s", metricName)
    }
}
```

#### HPA Configuration

**ScyllaCluster CRD with HPA spec**:
```yaml
apiVersion: scylla.scylladb.com/v1
kind: ScyllaCluster
metadata:
  name: production-cluster
  namespace: scylla
spec:
  version: 5.2.0
  datacenter:
    name: us-east-1
    racks:
      - name: rack-a
        members: 3  # Initial size
        resources:
          requests:
            cpu: 8
            memory: 32Gi
          limits:
            cpu: 8
            memory: 32Gi
  
  # NEW: Auto-scaling configuration
  autoscaling:
    enabled: true
    minReplicas: 3
    maxReplicas: 12
    
    # Scale up policies
    scaleUp:
      behavior:
        stabilizationWindowSeconds: 300  # Wait 5min before scaling up
        policies:
          - type: Percent
            value: 50  # Increase by 50% at a time
            periodSeconds: 60
          - type: Pods
            value: 2   # Or add 2 pods at a time (whichever is larger)
            periodSeconds: 60
    
    # Scale down policies (more conservative)
    scaleDown:
      behavior:
        stabilizationWindowSeconds: 900  # Wait 15min before scaling down
        policies:
          - type: Pods
            value: 1   # Remove 1 pod at a time
            periodSeconds: 300
    
    # Metrics-based triggers
    metrics:
      - type: Resource
        resource:
          name: cpu
          target:
            type: Utilization
            averageUtilization: 70  # Scale when CPU >70%
      
      - type: External
        external:
          metric:
            name: scylla_database_total_reads
          target:
            type: AverageValue
            averageValue: "100k"  # Scale when >100K reads/sec/node
      
      - type: External
        external:
          metric:
            name: scylla_storage_proxy_coordinator_read_latency_p99
          target:
            type: Value
            value: "10"  # Scale when P99 latency >10ms (in ms)
```

### 2. Automated Tablet Rebalancing

**Tablet migration on topology changes**:
```go
// pkg/controller/scyllacluster/tablet_rebalancer.go

type TabletRebalancer struct {
    scyllaClient *ScyllaClient
    k8sClient    client.Client
}

func (r *TabletRebalancer) RebalanceAfterScaleEvent(
    ctx context.Context,
    cluster *scyllav1.ScyllaCluster,
    scaleDirection ScaleDirection) error {
    
    // Get current tablet distribution
    tablets, err := r.scyllaClient.GetTabletDistribution(
        ctx, cluster.Name)
    if err != nil {
        return err
    }
    
    // Calculate optimal distribution
    plan := r.calculateRebalancePlan(tablets, scaleDirection)
    
    if len(plan.Migrations) == 0 {
        log.Info("No rebalancing needed")
        return nil
    }
    
    log.Info("Executing tablet rebalancing",
            "migrations", len(plan.Migrations),
            "estimated_duration", plan.EstimatedDuration)
    
    // Execute migrations with rate limiting
    return r.executeMigrations(ctx, plan)
}

func (r *TabletRebalancer) calculateRebalancePlan(
    currentDist *TabletDistribution,
    scaleDir ScaleDirection) *RebalancePlan {
    
    plan := &RebalancePlan{
        Migrations: []TabletMigration{},
    }
    
    // Calculate target load per node
    totalTablets := currentDist.TotalTabletCount()
    nodeCount := len(currentDist.Nodes)
    targetPerNode := totalTablets / nodeCount
    tolerance := targetPerNode / 10  // 10% variance allowed
    
    // Identify overloaded and underloaded nodes
    overloaded := []NodeLoad{}
    underloaded := []NodeLoad{}
    
    for _, node := range currentDist.Nodes {
        load := node.TabletCount()
        
        if load > targetPerNode + tolerance {
            overloaded = append(overloaded, NodeLoad{
                Node: node,
                Excess: load - targetPerNode,
            })
        } else if load < targetPerNode - tolerance {
            underloaded = append(underloaded, NodeLoad{
                Node: node,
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
            TabletID: tablet.ID,
            From: source.Node.HostID,
            To: dest.Node.HostID,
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
    
    return plan
}
```

### 3. Spot Instance Support

**Spot termination handler**:
```go
// pkg/controller/scyllacluster/spot_handler.go

type SpotInstanceHandler struct {
    k8sClient client.Client
    scyllaClient *ScyllaClient
}

// HandleTerminationNotice is called when spot termination notice received
func (h *SpotInstanceHandler) HandleTerminationNotice(
    ctx context.Context,
    nodeName string,
    terminationTime time.Time) error {
    
    logger := log.FromContext(ctx).WithValues("node", nodeName)
    
    // Time until termination (usually 2 minutes for spot instances)
    timeRemaining := time.Until(terminationTime)
    
    logger.Info("Spot instance termination notice received",
               "time_remaining", timeRemaining)
    
    if timeRemaining < 30*time.Second {
        return fmt.Errorf("insufficient time to drain node safely")
    }
    
    // Find ScyllaDB pod on this node
    pod, err := h.findScyllaPodOnNode(ctx, nodeName)
    if err != nil {
        return err
    }
    
    cluster, err := h.getClusterForPod(ctx, pod)
    if err != nil {
        return err
    }
    
    // Initiate graceful decommission
    return h.gracefulDecommission(ctx, cluster, pod, timeRemaining)
}

func (h *SpotInstanceHandler) gracefulDecommission(
    ctx context.Context,
    cluster *scyllav1.ScyllaCluster,
    pod *corev1.Pod,
    timeRemaining time.Duration) error {
    
    logger := log.FromContext(ctx)
    
    // 1. Mark node as draining (prevents new operations)
    if err := h.scyllaClient.DrainNode(ctx, pod.Status.PodIP); err != nil {
        return err
    }
    
    // 2. If tablets enabled: migrate tablets off this node
    if cluster.Spec.Features != nil && cluster.Spec.Features.Tablets {
        logger.Info("Migrating tablets off terminating node")
        
        if err := h.migrateTabletsOffNode(ctx, cluster, pod); err != nil {
            // If migration fails, fall back to standard decommission
            logger.Error(err, "Tablet migration failed, falling back")
        }
    }
    
    // 3. Decommission node (streams data to other replicas)
    logger.Info("Starting node decommission")
    
    decommissionCtx, cancel := context.WithTimeout(
        ctx, timeRemaining - 30*time.Second)  // Leave 30s buffer
    defer cancel()
    
    if err := h.scyllaClient.DecommissionNode(
        decommissionCtx, pod.Status.PodIP); err != nil {
        return fmt.Errorf("decommission failed: %w", err)
    }
    
    logger.Info("Node decommissioned successfully")
    
    // 4. Delete pod (will be replaced by StatefulSet controller)
    return h.k8sClient.Delete(ctx, pod)
}
```

### 4. Pod Disruption Budget Management

**Dynamic PDB based on cluster state**:
```go
// pkg/controller/scyllacluster/pdb.go

func (r *ScyllaClusterReconciler) reconcilePodDisruptionBudget(
    ctx context.Context,
    cluster *scyllav1.ScyllaCluster) error {
    
    pdb := &policyv1.PodDisruptionBudget{
        ObjectMeta: metav1.ObjectMeta{
            Name:      cluster.Name + "-pdb",
            Namespace: cluster.Namespace,
        },
    }
    
    _, err := controllerutil.CreateOrUpdate(ctx, r.Client, pdb, func() error {
        // Set cluster as owner
        if err := controllerutil.SetControllerReference(
            cluster, pdb, r.Scheme); err != nil {
            return err
        }
        
        // Calculate safe disruption budget
        budget := r.calculateDisruptionBudget(cluster)
        
        pdb.Spec = policyv1.PodDisruptionBudgetSpec{
            Selector: &metav1.LabelSelector{
                MatchLabels: map[string]string{
                    "app.kubernetes.io/name": "scylla",
                    "scylla/cluster": cluster.Name,
                },
            },
            MaxUnavailable: &budget,
        }
        
        return nil
    })
    
    return err
}

func (r *ScyllaClusterReconciler) calculateDisruptionBudget(
    cluster *scyllav1.ScyllaCluster) intstr.IntOrString {
    
    replicas := cluster.Spec.Datacenter.Racks[0].Members
    rf := cluster.Spec.ReplicationFactor
    
    // Rules:
    // 1. Never allow disruption that breaks quorum
    // 2. For RF=3, allow max 1 disruption
    // 3. For RF=5, allow max 2 disruptions
    // 4. Scale proportionally for larger RF
    
    maxDisruption := (rf - 1) / 2  // Quorum formula
    
    // Be conservative: allow one less than quorum loss
    if maxDisruption > 1 {
        maxDisruption--
    }
    
    return intstr.FromInt(maxDisruption)
}
```

### 5. Zero-Downtime Upgrade Coordination

**Safe rolling upgrade controller**:
```go
// pkg/controller/scyllacluster/upgrade.go

type UpgradeCoordinator struct {
    k8sClient    client.Client
    scyllaClient *ScyllaClient
}

func (u *UpgradeCoordinator) PerformRollingUpgrade(
    ctx context.Context,
    cluster *scyllav1.ScyllaCluster,
    targetVersion string) error {
    
    logger := log.FromContext(ctx)
    logger.Info("Starting rolling upgrade",
               "from", cluster.Status.Version,
               "to", targetVersion)
    
    // Get all pods
    pods, err := u.getClusterPods(ctx, cluster)
    if err != nil {
        return err
    }
    
    // Upgrade one pod at a time
    for i, pod := range pods {
        logger.Info("Upgrading pod",
                   "pod", pod.Name,
                   "progress", fmt.Sprintf("%d/%d", i+1, len(pods)))
        
        // 1. Wait for cluster to be healthy
        if err := u.waitForHealthyCluster(ctx, cluster); err != nil {
            return err
        }
        
        // 2. Drain node (for tablets, migrate tablets off)
        if err := u.drainNode(ctx, cluster, &pod); err != nil {
            return err
        }
        
        // 3. Delete pod (StatefulSet will recreate with new version)
        if err := u.k8sClient.Delete(ctx, &pod); err != nil {
            return err
        }
        
        // 4. Wait for new pod to be ready
        if err := u.waitForPodReady(ctx, cluster, pod.Name); err != nil {
            return err
        }
        
        // 5. Wait for node to join cluster
        if err := u.waitForNodeNormal(ctx, cluster, pod.Name); err != nil {
            return err
        }
        
        logger.Info("Pod upgraded successfully", "pod", pod.Name)
    }
    
    logger.Info("Rolling upgrade completed")
    return nil
}
```

## Configuration

**Complete ScyllaCluster CRD example**:
```yaml
apiVersion: scylla.scylladb.com/v1
kind: ScyllaCluster
metadata:
  name: production-cluster
  namespace: scylla
spec:
  version: "5.2.0"
  
  # Datacenter configuration
  datacenter:
    name: us-east-1
    racks:
      - name: rack-a
        members: 3
        storage:
          capacity: 1Ti
          storageClassName: fast-ssd
        resources:
          requests:
            cpu: "16"
            memory: "64Gi"
          limits:
            cpu: "16"
            memory: "64Gi"
  
  # Auto-scaling (NEW)
  autoscaling:
    enabled: true
    minReplicas: 3
    maxReplicas: 12
    metrics:
      - type: Resource
        resource:
          name: cpu
          target:
            type: Utilization
            averageUtilization: 70
      - type: External
        external:
          metric:
            name: scylla_database_total_reads
          target:
            type: AverageValue
            averageValue: "100k"
  
  # Spot instance configuration (NEW)
  spotInstances:
    enabled: true
    terminationGracePeriodSeconds: 120
    fallbackToOnDemand: true
  
  # Pod disruption budget (NEW)
  podDisruptionBudget:
    maxUnavailable: 1
  
  # Observability (NEW)
  observability:
    prometheus:
      enabled: true
      serviceMonitor: true
    grafana:
      enabled: true
      dashboards: true
  
  # Upgrade configuration (NEW)
  upgradePolicy:
    mode: Rolling
    autoApprove: false  # Require manual approval
    podUpdateStrategy:
      type: RollingUpdate
      rollingUpdate:
        maxUnavailable: 1
```

## Performance Impact

**Resource overhead**:
```
Operator without enhancements:
- CPU: 100m (0.1 cores)
- Memory: 128Mi
- Reconciliation frequency: 30s

Operator with enhancements:
- CPU: 250m (0.25 cores)
- Memory: 256Mi
- Reconciliation frequency: 30s (unchanged)
- Additional: Metrics collection every 15s

Cost: Minimal (<$5/month for operator resources)
Benefit: 30-50% cost savings from auto-scaling + spot instances
```

## Drawbacks

1. **Complexity**: Significantly more complex operator logic
2. **State Management**: Requires careful state tracking during migrations
3. **Failure Modes**: More things that can go wrong during automation
4. **Testing**: Extensive testing needed for edge cases
5. **Resource Overhead**: Operator consumes more CPU/memory

## Alternatives

### Alternative 1: External Auto-Scaler

Use Kubernetes Cluster Autoscaler + manual ScyllaDB scaling.

**Pros**: Simpler, uses standard K8s tools
**Cons**: Manual coordination, slower response, no tablet awareness

### Alternative 2: Operator-Based Manual Scaling

Keep operator but require manual scaling commands.

**Pros**: Full control, simpler logic
**Cons**: Doesn't solve operational burden

## Unresolved Questions

1. **HPA Metric Selection**: Which metrics best predict need for scaling?
2. **Scaling Velocity**: How fast should auto-scaling respond?
3. **Multi-DC Scaling**: How to coordinate scaling across datacenters?
4. **Spot Instance Diversity**: Should operator manage multiple spot pools?

## Implementation Plan

### Phase 1: HPA Integration (Months 1-2)
- [ ] Custom metrics API implementation
- [ ] HPA controller logic
- [ ] Scale-up automation
- [ ] Scale-down automation
- [ ] Unit tests

### Phase 2: Tablet Rebalancing (Months 3-4)
- [ ] Tablet distribution calculation
- [ ] Migration planning algorithm
- [ ] Execution with rate limiting
- [ ] Integration tests

### Phase 3: Spot Instance Support (Month 5)
- [ ] Termination notice handler
- [ ] Graceful decommission logic
- [ ] Tablet migration on termination
- [ ] Testing with spot instances

### Phase 4: Observability & Production (Months 6-8)
- [ ] Prometheus integration
- [ ] Grafana dashboard templates
- [ ] PDB management
- [ ] End-to-end testing
- [ ] Documentation
- [ ] Production validation

## Success Metrics

- **Automation Rate**: >90% of scale events handled automatically
- **Scale-Up Time**: <15 minutes (from trigger to ready)
- **Scale-Down Safety**: 0 data loss incidents
- **Spot Interruption Handling**: >95% graceful terminations
- **Cost Reduction**: 30-50% with spot instances

## References

- [Kubernetes HPA](https://kubernetes.io/docs/tasks/run-application/horizontal-pod-autoscale/)
- [Karpenter](https://karpenter.sh/)
- [ScyllaDB Operator](https://operator.docs.scylladb.com/)
- [Blog: Kubernetes Operations](../blog-series-outline.md#proposal-7-kubernetes-native-operator-enhancements)

## Related RFCs

- RFC 0001: OpenTelemetry Integration (metrics for HPA)
- RFC 0004: Tiered Storage (related to cost optimization)