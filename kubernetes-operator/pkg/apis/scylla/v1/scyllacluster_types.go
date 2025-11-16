package v1

import (
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
)

// ScyllaClusterSpec defines the desired state of ScyllaCluster
type ScyllaClusterSpec struct {
	// Version of ScyllaDB to deploy
	Version string `json:"version"`

	// Datacenter configuration
	Datacenter DatacenterSpec `json:"datacenter"`

	// ReplicationFactor for the cluster
	// +optional
	ReplicationFactor int `json:"replicationFactor,omitempty"`

	// Autoscaling configuration (NEW)
	// +optional
	Autoscaling *AutoscalingSpec `json:"autoscaling,omitempty"`

	// SpotInstances configuration (NEW)
	// +optional
	SpotInstances *SpotInstancesSpec `json:"spotInstances,omitempty"`

	// PodDisruptionBudget configuration (NEW)
	// +optional
	PodDisruptionBudget *PodDisruptionBudgetSpec `json:"podDisruptionBudget,omitempty"`

	// Observability configuration (NEW)
	// +optional
	Observability *ObservabilitySpec `json:"observability,omitempty"`

	// UpgradePolicy configuration (NEW)
	// +optional
	UpgradePolicy *UpgradePolicySpec `json:"upgradePolicy,omitempty"`

	// Features configuration
	// +optional
	Features *FeaturesSpec `json:"features,omitempty"`
}

// DatacenterSpec defines a ScyllaDB datacenter
type DatacenterSpec struct {
	Name  string     `json:"name"`
	Racks []RackSpec `json:"racks"`
}

// RackSpec defines a rack in a datacenter
type RackSpec struct {
	Name      string                      `json:"name"`
	Members   int32                       `json:"members"`
	Storage   *StorageSpec                `json:"storage,omitempty"`
	Resources corev1.ResourceRequirements `json:"resources,omitempty"`
}

// StorageSpec defines storage configuration
type StorageSpec struct {
	Capacity         string `json:"capacity"`
	StorageClassName string `json:"storageClassName,omitempty"`
}

// AutoscalingSpec defines autoscaling configuration for the cluster
type AutoscalingSpec struct {
	// Enabled indicates whether autoscaling is enabled
	Enabled bool `json:"enabled"`

	// MinReplicas is the minimum number of replicas
	MinReplicas int32 `json:"minReplicas"`

	// MaxReplicas is the maximum number of replicas
	MaxReplicas int32 `json:"maxReplicas"`

	// ScaleUp behavior configuration
	// +optional
	ScaleUp *ScalingBehavior `json:"scaleUp,omitempty"`

	// ScaleDown behavior configuration
	// +optional
	ScaleDown *ScalingBehavior `json:"scaleDown,omitempty"`

	// Metrics to use for autoscaling
	Metrics []MetricSpec `json:"metrics,omitempty"`
}

// ScalingBehavior defines scaling behavior policies
type ScalingBehavior struct {
	// StabilizationWindowSeconds is the window for stabilization
	StabilizationWindowSeconds int32 `json:"stabilizationWindowSeconds,omitempty"`

	// Policies for scaling
	Policies []ScalingPolicy `json:"policies,omitempty"`
}

// ScalingPolicy defines a single scaling policy
type ScalingPolicy struct {
	// Type of the policy (Percent or Pods)
	Type string `json:"type"`

	// Value is the amount to scale
	Value int32 `json:"value"`

	// PeriodSeconds is the period for the policy
	PeriodSeconds int32 `json:"periodSeconds"`
}

// MetricSpec defines a metric to use for autoscaling
type MetricSpec struct {
	// Type of metric (Resource, External, etc.)
	Type string `json:"type"`

	// Resource metric (for CPU, memory)
	// +optional
	Resource *ResourceMetricSource `json:"resource,omitempty"`

	// External metric (for custom metrics)
	// +optional
	External *ExternalMetricSource `json:"external,omitempty"`
}

// ResourceMetricSource defines a resource-based metric
type ResourceMetricSource struct {
	Name   string       `json:"name"`
	Target MetricTarget `json:"target"`
}

// ExternalMetricSource defines an external metric
type ExternalMetricSource struct {
	Metric MetricIdentifier `json:"metric"`
	Target MetricTarget     `json:"target"`
}

// MetricIdentifier identifies a metric
type MetricIdentifier struct {
	Name string `json:"name"`
}

// MetricTarget defines the target for a metric
type MetricTarget struct {
	Type               string `json:"type"`
	AverageUtilization *int32 `json:"averageUtilization,omitempty"`
	AverageValue       string `json:"averageValue,omitempty"`
	Value              string `json:"value,omitempty"`
}

// SpotInstancesSpec defines spot instance configuration
type SpotInstancesSpec struct {
	// Enabled indicates whether spot instances are enabled
	Enabled bool `json:"enabled"`

	// TerminationGracePeriodSeconds for graceful shutdown
	TerminationGracePeriodSeconds int32 `json:"terminationGracePeriodSeconds,omitempty"`

	// FallbackToOnDemand if spot instances are unavailable
	FallbackToOnDemand bool `json:"fallbackToOnDemand,omitempty"`
}

// PodDisruptionBudgetSpec defines PDB configuration
type PodDisruptionBudgetSpec struct {
	// MaxUnavailable pods during disruptions
	MaxUnavailable *intstr.IntOrString `json:"maxUnavailable,omitempty"`

	// MinAvailable pods during disruptions
	MinAvailable *intstr.IntOrString `json:"minAvailable,omitempty"`
}

// ObservabilitySpec defines observability configuration
type ObservabilitySpec struct {
	// Prometheus configuration
	// +optional
	Prometheus *PrometheusSpec `json:"prometheus,omitempty"`

	// Grafana configuration
	// +optional
	Grafana *GrafanaSpec `json:"grafana,omitempty"`
}

// PrometheusSpec defines Prometheus integration
type PrometheusSpec struct {
	Enabled        bool `json:"enabled"`
	ServiceMonitor bool `json:"serviceMonitor,omitempty"`
}

// GrafanaSpec defines Grafana integration
type GrafanaSpec struct {
	Enabled    bool `json:"enabled"`
	Dashboards bool `json:"dashboards,omitempty"`
}

// UpgradePolicySpec defines upgrade policy configuration
type UpgradePolicySpec struct {
	// Mode for upgrades (Rolling, etc.)
	Mode string `json:"mode"`

	// AutoApprove upgrades without manual intervention
	AutoApprove bool `json:"autoApprove,omitempty"`

	// PodUpdateStrategy for rolling updates
	// +optional
	PodUpdateStrategy *PodUpdateStrategy `json:"podUpdateStrategy,omitempty"`
}

// PodUpdateStrategy defines how pods should be updated
type PodUpdateStrategy struct {
	Type          string              `json:"type"`
	RollingUpdate *RollingUpdateSpec  `json:"rollingUpdate,omitempty"`
}

// RollingUpdateSpec defines rolling update configuration
type RollingUpdateSpec struct {
	MaxUnavailable *intstr.IntOrString `json:"maxUnavailable,omitempty"`
}

// FeaturesSpec defines feature flags
type FeaturesSpec struct {
	// Tablets enable tablet-based replication
	Tablets bool `json:"tablets,omitempty"`
}

// ScyllaClusterStatus defines the observed state of ScyllaCluster
type ScyllaClusterStatus struct {
	// Version currently running
	Version string `json:"version,omitempty"`

	// ReadyReplicas count
	ReadyReplicas int32 `json:"readyReplicas,omitempty"`

	// CurrentReplicas count
	CurrentReplicas int32 `json:"currentReplicas,omitempty"`

	// Conditions represent the latest available observations
	Conditions []metav1.Condition `json:"conditions,omitempty"`

	// UpgradeStatus tracks upgrade progress
	// +optional
	UpgradeStatus *UpgradeStatus `json:"upgradeStatus,omitempty"`

	// RebalanceStatus tracks tablet rebalancing
	// +optional
	RebalanceStatus *RebalanceStatus `json:"rebalanceStatus,omitempty"`
}

// UpgradeStatus tracks the status of an upgrade
type UpgradeStatus struct {
	// State of the upgrade
	State string `json:"state"`

	// FromVersion being upgraded from
	FromVersion string `json:"fromVersion,omitempty"`

	// ToVersion being upgraded to
	ToVersion string `json:"toVersion,omitempty"`

	// CurrentPod being upgraded
	CurrentPod string `json:"currentPod,omitempty"`

	// Progress (e.g., "3/9")
	Progress string `json:"progress,omitempty"`
}

// RebalanceStatus tracks tablet rebalancing status
type RebalanceStatus struct {
	// State of rebalancing (Idle, InProgress, Completed, Failed)
	State string `json:"state"`

	// TotalMigrations planned
	TotalMigrations int `json:"totalMigrations,omitempty"`

	// CompletedMigrations count
	CompletedMigrations int `json:"completedMigrations,omitempty"`

	// EstimatedDuration for completion
	EstimatedDuration string `json:"estimatedDuration,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Version",type=string,JSONPath=`.spec.version`
// +kubebuilder:printcolumn:name="Ready",type=integer,JSONPath=`.status.readyReplicas`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// ScyllaCluster is the Schema for the scyllaclusters API
type ScyllaCluster struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   ScyllaClusterSpec   `json:"spec,omitempty"`
	Status ScyllaClusterStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// ScyllaClusterList contains a list of ScyllaCluster
type ScyllaClusterList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []ScyllaCluster `json:"items"`
}

func init() {
	SchemeBuilder.Register(&ScyllaCluster{}, &ScyllaClusterList{})
}
