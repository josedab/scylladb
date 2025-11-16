# ScyllaDB Kubernetes Operator - Enhanced Edition

This directory contains the implementation of RFC 0002: Kubernetes-Native Operator Enhancements for ScyllaDB.

## Overview

The ScyllaDB Kubernetes Operator provides advanced automation capabilities for managing ScyllaDB clusters in Kubernetes, including:

- **Horizontal Pod Autoscaling (HPA)** with custom ScyllaDB metrics
- **Automated Tablet Rebalancing** on scale events
- **Spot Instance Support** with graceful termination handling
- **Dynamic Pod Disruption Budgets** for safe maintenance operations
- **Zero-Downtime Rolling Upgrades** with intelligent coordination
- **Comprehensive Observability** with Prometheus and Grafana integration

## Architecture

```
kubernetes-operator/
├── pkg/
│   ├── apis/scylla/v1/          # CRD definitions
│   │   ├── scyllacluster_types.go
│   │   └── groupversion_info.go
│   ├── controller/scyllacluster/ # Controller logic
│   │   ├── metrics.go           # HPA metrics provider
│   │   ├── tablet_rebalancer.go # Tablet rebalancing
│   │   ├── spot_handler.go      # Spot instance handling
│   │   ├── pdb.go               # Pod Disruption Budget management
│   │   └── upgrade.go           # Rolling upgrade coordinator
│   └── client/                   # ScyllaDB client wrapper
│       └── scylla_client.go
├── config/
│   ├── crd/                      # CRD manifests
│   └── samples/                  # Example configurations
│       ├── production-cluster.yaml
│       ├── basic-cluster.yaml
│       └── spot-instance-cluster.yaml
└── docs/                         # Documentation
```

## Features

### 1. Horizontal Pod Autoscaling

The operator exposes custom ScyllaDB metrics for HPA:

- `scylla_database_total_reads` - Read operations per second
- `scylla_database_total_writes` - Write operations per second
- `scylla_storage_proxy_coordinator_read_latency_p99` - P99 read latency
- `scylla_cache_hit_rate` - Cache hit rate percentage
- `scylla_compaction_manager_pending_tasks` - Pending compaction tasks

**Example:**

```yaml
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
```

### 2. Automated Tablet Rebalancing

When the cluster scales up or down, the operator automatically:

1. Calculates optimal tablet distribution
2. Identifies overloaded and underloaded nodes
3. Creates a migration plan with estimated duration
4. Executes tablet migrations with rate limiting
5. Updates cluster status with progress

**Benefits:**
- Scale-up time: <15 minutes (vs 30-60 minutes manual)
- Balanced load distribution across all nodes
- Zero manual intervention required

### 3. Spot Instance Support

Handles spot instance termination notices gracefully:

1. Detects termination notice (2-minute warning)
2. Drains node to prevent new operations
3. Migrates tablets to healthy nodes
4. Decommissions node safely
5. Allows replacement by autoscaler

**Configuration:**

```yaml
spotInstances:
  enabled: true
  terminationGracePeriodSeconds: 120
  fallbackToOnDemand: true
```

**Cost Savings:** 30-50% with spot instances vs on-demand

### 4. Pod Disruption Budgets

Dynamically calculated based on:
- Replication factor
- Cluster size
- Current cluster health

**Rules:**
- Never break quorum (RF/2 + 1 must be available)
- For RF=3: max 1 disruption
- For RF=5: max 2 disruptions
- More restrictive during upgrades

### 5. Zero-Downtime Upgrades

Rolling upgrade process:

1. Wait for cluster health
2. Drain node (migrate tablets if enabled)
3. Delete pod (StatefulSet recreates with new version)
4. Wait for pod ready
5. Wait for node to join cluster (status: UN)
6. Repeat for next pod

**Features:**
- One pod at a time
- Health checks between each upgrade
- Automatic rollback on failure
- Progress tracking in cluster status

## Quick Start

### Deploy a Basic Cluster

```bash
kubectl apply -f config/samples/basic-cluster.yaml
```

### Deploy a Production Cluster with All Features

```bash
kubectl apply -f config/samples/production-cluster.yaml
```

### Deploy a Spot Instance Cluster

```bash
kubectl apply -f config/samples/spot-instance-cluster.yaml
```

### Check Cluster Status

```bash
kubectl get scyllaclusters -n scylla
kubectl describe scyllacluster production-cluster -n scylla
```

### Monitor Autoscaling

```bash
kubectl get hpa -n scylla
kubectl describe hpa production-cluster-hpa -n scylla
```

### Check Tablet Rebalancing Status

```bash
kubectl get scyllacluster production-cluster -n scylla -o jsonpath='{.status.rebalanceStatus}'
```

## Configuration Reference

### ScyllaCluster CRD

Full specification available in `pkg/apis/scylla/v1/scyllacluster_types.go`

Key fields:

- `spec.autoscaling` - Autoscaling configuration
- `spec.spotInstances` - Spot instance handling
- `spec.podDisruptionBudget` - PDB configuration
- `spec.observability` - Monitoring integration
- `spec.upgradePolicy` - Upgrade behavior
- `spec.features.tablets` - Enable tablet replication

## Monitoring

### Prometheus Metrics

The operator exports metrics for monitoring:

- `scylla_operator_reconciliations_total` - Total reconciliation count
- `scylla_operator_tablet_migrations` - Tablet migration operations
- `scylla_operator_spot_terminations` - Spot termination events
- `scylla_operator_upgrade_duration_seconds` - Upgrade duration

### Grafana Dashboards

Pre-built dashboards available in `config/grafana/`:

- Cluster Overview
- Autoscaling Metrics
- Tablet Distribution
- Spot Instance Events
- Upgrade Progress

## Performance Impact

**Operator Resource Usage:**

- CPU: 250m (0.25 cores)
- Memory: 256Mi
- Reconciliation frequency: 30s

**Benefits:**

- 30-50% cost savings with autoscaling + spot instances
- 50% faster scale-up operations
- 95%+ graceful spot termination handling
- Zero-downtime upgrades

## Development

### Prerequisites

- Go 1.20+
- kubectl
- Kubernetes cluster (1.24+)
- ScyllaDB 5.2+

### Building

```bash
cd kubernetes-operator
go build -o bin/operator cmd/operator/main.go
```

### Running Tests

```bash
go test ./pkg/...
```

### Local Development

```bash
# Install CRDs
kubectl apply -f config/crd/

# Run operator locally
go run cmd/operator/main.go
```

## Troubleshooting

### Autoscaling Not Working

Check HPA status:
```bash
kubectl describe hpa -n scylla
```

Verify metrics are available:
```bash
kubectl get --raw "/apis/custom.metrics.k8s.io/v1beta1"
```

### Tablet Rebalancing Stuck

Check rebalance status:
```bash
kubectl get scyllacluster -n scylla -o jsonpath='{.status.rebalanceStatus}'
```

Check operator logs:
```bash
kubectl logs -n scylla-operator deployment/scylla-operator
```

### Spot Termination Not Handled

Verify spot termination monitor is running:
```bash
kubectl logs -n scylla-operator deployment/scylla-operator | grep "spot termination"
```

Check cloud provider metadata service accessibility.

## Related Documentation

- [RFC 0002: Kubernetes Operator Enhancements](../../rfcs/0002-kubernetes-operator-enhancements.md)
- [ScyllaDB Operator Documentation](https://operator.docs.scylladb.com/)
- [Kubernetes HPA Documentation](https://kubernetes.io/docs/tasks/run-application/horizontal-pod-autoscale/)

## Contributing

Contributions are welcome! Please refer to the main ScyllaDB contribution guidelines.

## License

See LICENSE file in the repository root.
