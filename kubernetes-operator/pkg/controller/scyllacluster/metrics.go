package scyllacluster

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"

	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

// ScyllaMetricsProvider implements custom metrics for HPA
type ScyllaMetricsProvider struct {
	k8sClient    client.Client
	httpClient   *http.Client
}

// NewScyllaMetricsProvider creates a new metrics provider
func NewScyllaMetricsProvider(k8sClient client.Client) *ScyllaMetricsProvider {
	return &ScyllaMetricsProvider{
		k8sClient:  k8sClient,
		httpClient: &http.Client{},
	}
}

// GetScyllaMetric retrieves metric from ScyllaDB metrics endpoint
// Query ScyllaDB metrics endpoint: http://scylla-node:9180/metrics
func (m *ScyllaMetricsProvider) GetScyllaMetric(
	ctx context.Context,
	namespace string,
	clusterName string,
	metricName string) (*resource.Quantity, error) {

	logger := log.FromContext(ctx)

	switch metricName {
	case "scylla_database_total_reads":
		return m.getReadThroughput(ctx, namespace, clusterName)

	case "scylla_database_total_writes":
		return m.getWriteThroughput(ctx, namespace, clusterName)

	case "scylla_storage_proxy_coordinator_read_latency_p99":
		return m.getP99ReadLatency(ctx, namespace, clusterName)

	case "scylla_cache_hit_rate":
		return m.getCacheHitRate(ctx, namespace, clusterName)

	case "scylla_compaction_manager_pending_tasks":
		return m.getCompactionBacklog(ctx, namespace, clusterName)

	default:
		logger.Error(nil, "Unknown metric requested", "metric", metricName)
		return nil, fmt.Errorf("unknown metric: %s", metricName)
	}
}

// getReadThroughput retrieves total read operations per second
func (m *ScyllaMetricsProvider) getReadThroughput(
	ctx context.Context,
	namespace string,
	clusterName string) (*resource.Quantity, error) {

	value, err := m.queryPrometheusMetric(ctx, namespace, clusterName,
		"scylla_database_total_reads")
	if err != nil {
		return nil, err
	}

	return resource.NewQuantity(value, resource.DecimalSI), nil
}

// getWriteThroughput retrieves total write operations per second
func (m *ScyllaMetricsProvider) getWriteThroughput(
	ctx context.Context,
	namespace string,
	clusterName string) (*resource.Quantity, error) {

	value, err := m.queryPrometheusMetric(ctx, namespace, clusterName,
		"scylla_database_total_writes")
	if err != nil {
		return nil, err
	}

	return resource.NewQuantity(value, resource.DecimalSI), nil
}

// getP99ReadLatency retrieves 99th percentile read latency
func (m *ScyllaMetricsProvider) getP99ReadLatency(
	ctx context.Context,
	namespace string,
	clusterName string) (*resource.Quantity, error) {

	value, err := m.queryPrometheusMetric(ctx, namespace, clusterName,
		"scylla_storage_proxy_coordinator_read_latency{quantile=\"0.99\"}")
	if err != nil {
		return nil, err
	}

	// Convert microseconds to milliseconds
	valueMs := value / 1000
	return resource.NewQuantity(valueMs, resource.DecimalSI), nil
}

// getCacheHitRate retrieves cache hit rate percentage
func (m *ScyllaMetricsProvider) getCacheHitRate(
	ctx context.Context,
	namespace string,
	clusterName string) (*resource.Quantity, error) {

	hits, err := m.queryPrometheusMetric(ctx, namespace, clusterName,
		"scylla_cache_row_hits")
	if err != nil {
		return nil, err
	}

	misses, err := m.queryPrometheusMetric(ctx, namespace, clusterName,
		"scylla_cache_row_misses")
	if err != nil {
		return nil, err
	}

	total := hits + misses
	if total == 0 {
		return resource.NewQuantity(100, resource.DecimalSI), nil
	}

	hitRate := (hits * 100) / total
	return resource.NewQuantity(hitRate, resource.DecimalSI), nil
}

// getCompactionBacklog retrieves pending compaction tasks
func (m *ScyllaMetricsProvider) getCompactionBacklog(
	ctx context.Context,
	namespace string,
	clusterName string) (*resource.Quantity, error) {

	value, err := m.queryPrometheusMetric(ctx, namespace, clusterName,
		"scylla_compaction_manager_pending_tasks")
	if err != nil {
		return nil, err
	}

	return resource.NewQuantity(value, resource.DecimalSI), nil
}

// queryPrometheusMetric queries the Prometheus/metrics endpoint
func (m *ScyllaMetricsProvider) queryPrometheusMetric(
	ctx context.Context,
	namespace string,
	clusterName string,
	metricName string) (int64, error) {

	logger := log.FromContext(ctx)

	// Get ScyllaDB pods for the cluster
	pods, err := m.getClusterPods(ctx, namespace, clusterName)
	if err != nil {
		return 0, fmt.Errorf("failed to get cluster pods: %w", err)
	}

	if len(pods) == 0 {
		return 0, fmt.Errorf("no pods found for cluster %s", clusterName)
	}

	// Query first pod (in production, would aggregate across all pods)
	pod := pods[0]
	metricsURL := fmt.Sprintf("http://%s:9180/metrics", pod)

	req, err := http.NewRequestWithContext(ctx, "GET", metricsURL, nil)
	if err != nil {
		return 0, fmt.Errorf("failed to create request: %w", err)
	}

	resp, err := m.httpClient.Do(req)
	if err != nil {
		logger.Error(err, "Failed to query metrics endpoint", "url", metricsURL)
		return 0, fmt.Errorf("failed to query metrics: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("metrics endpoint returned status %d", resp.StatusCode)
	}

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return 0, fmt.Errorf("failed to read response: %w", err)
	}

	// Parse Prometheus metrics format
	value, err := m.parsePrometheusMetric(string(body), metricName)
	if err != nil {
		return 0, fmt.Errorf("failed to parse metric %s: %w", metricName, err)
	}

	return value, nil
}

// parsePrometheusMetric parses a value from Prometheus text format
func (m *ScyllaMetricsProvider) parsePrometheusMetric(body string, metricName string) (int64, error) {
	lines := strings.Split(body, "\n")

	for _, line := range lines {
		// Skip comments and empty lines
		if strings.HasPrefix(line, "#") || strings.TrimSpace(line) == "" {
			continue
		}

		// Look for metric name
		if strings.HasPrefix(line, metricName) {
			parts := strings.Fields(line)
			if len(parts) >= 2 {
				// Last field should be the value
				valueStr := parts[len(parts)-1]
				value, err := strconv.ParseFloat(valueStr, 64)
				if err != nil {
					return 0, fmt.Errorf("failed to parse value %s: %w", valueStr, err)
				}
				return int64(value), nil
			}
		}
	}

	return 0, fmt.Errorf("metric not found: %s", metricName)
}

// getClusterPods returns pod IPs for a ScyllaDB cluster
func (m *ScyllaMetricsProvider) getClusterPods(
	ctx context.Context,
	namespace string,
	clusterName string) ([]string, error) {

	// In a real implementation, would list pods with label selector
	// and return their IPs. For now, return a placeholder.
	// This would use the k8sClient to list pods:
	// pods := &corev1.PodList{}
	// err := m.k8sClient.List(ctx, pods, client.InNamespace(namespace),
	//     client.MatchingLabels{"scylla/cluster": clusterName})

	return []string{
		fmt.Sprintf("%s-0.%s.%s.svc.cluster.local", clusterName, clusterName, namespace),
	}, nil
}

// AggregateMetricAcrossNodes aggregates a metric value across all cluster nodes
func (m *ScyllaMetricsProvider) AggregateMetricAcrossNodes(
	ctx context.Context,
	namespace string,
	clusterName string,
	metricName string,
	aggregationType string) (*resource.Quantity, error) {

	logger := log.FromContext(ctx)

	pods, err := m.getClusterPods(ctx, namespace, clusterName)
	if err != nil {
		return nil, err
	}

	var total int64
	var max int64
	var min int64 = 9223372036854775807 // Max int64

	for _, pod := range pods {
		value, err := m.queryPodMetric(ctx, pod, metricName)
		if err != nil {
			logger.Error(err, "Failed to query pod metric", "pod", pod)
			continue
		}

		total += value
		if value > max {
			max = value
		}
		if value < min {
			min = value
		}
	}

	var result int64
	switch aggregationType {
	case "sum":
		result = total
	case "average":
		result = total / int64(len(pods))
	case "max":
		result = max
	case "min":
		result = min
	default:
		return nil, fmt.Errorf("unknown aggregation type: %s", aggregationType)
	}

	return resource.NewQuantity(result, resource.DecimalSI), nil
}

// queryPodMetric queries a specific pod's metric
func (m *ScyllaMetricsProvider) queryPodMetric(
	ctx context.Context,
	podIP string,
	metricName string) (int64, error) {

	metricsURL := fmt.Sprintf("http://%s:9180/metrics", podIP)

	req, err := http.NewRequestWithContext(ctx, "GET", metricsURL, nil)
	if err != nil {
		return 0, err
	}

	resp, err := m.httpClient.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("status %d", resp.StatusCode)
	}

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return 0, err
	}

	return m.parsePrometheusMetric(string(body), metricName)
}
