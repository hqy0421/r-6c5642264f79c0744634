package metrics

import (
	"testing"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

var fakeK8sClient = fake.NewFakeClient()

func TestRegisterKubeVersion(t *testing.T) {
	tests := []struct {
		name          string
		report        KubeVersionReport
		expectedValue float64
		expectedNext  string
		expectedState string
	}{
		{
			name: "cluster is up to date",
			report: KubeVersionReport{
				IsLatest:     true,
				Current:      "v1.28.2",
				Latest:       "v1.28.2",
				Next:         "",
				Channel:      "stable",
				UpgradeState: "not_needed",
			},
			expectedValue: 1.0,
			expectedNext:  "",
			expectedState: "not_needed",
		},
		{
			name: "cluster needs update with verified next step",
			report: KubeVersionReport{
				IsLatest:     false,
				Current:      "v1.27.1",
				Latest:       "v1.28.2",
				Next:         "v1.28.2",
				Channel:      "stable",
				UpgradeState: "verified",
			},
			expectedValue: 0.0,
			expectedNext:  "v1.28.2",
			expectedState: "verified",
		},
		{
			name: "cluster is ahead of stable",
			report: KubeVersionReport{
				IsLatest:     true,
				Current:      "v1.29.0",
				Latest:       "v1.28.2",
				Next:         "",
				Channel:      "stable",
				UpgradeState: "not_needed",
			},
			expectedValue: 1.0,
			expectedNext:  "",
			expectedState: "not_needed",
		},
		{
			name: "latest channel with pre-release keeps original version",
			report: KubeVersionReport{
				IsLatest:     false,
				Current:      "v1.28.1",
				Latest:       "v1.29.0-alpha.1",
				Next:         "v1.29.0-alpha.1",
				Channel:      "latest",
				UpgradeState: "verified",
			},
			expectedValue: 0.0,
			expectedNext:  "v1.29.0-alpha.1",
			expectedState: "verified",
		},
		{
			name: "unverifiable path reports no next version",
			report: KubeVersionReport{
				IsLatest:     false,
				Current:      "v1.25.0",
				Latest:       "v1.29.0",
				Next:         "",
				Channel:      "stable",
				UpgradeState: "unverifiable",
			},
			expectedValue: 0.0,
			expectedNext:  "",
			expectedState: "unverifiable",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Create a new metrics instance for each test to avoid interference
			registry := prometheus.NewRegistry()
			m := New(logrus.NewEntry(logrus.New()), registry, fakeK8sClient)

			// Register the Kubernetes version
			m.RegisterKubeVersion(tt.report)

			// Gather metrics
			metricFamilies, err := registry.Gather()
			require.NoError(t, err)

			// Find the kubernetes version metric
			var kubeMetric *dto.MetricFamily
			for _, mf := range metricFamilies {
				if mf.GetName() == "version_checker_is_latest_kube_version" {
					kubeMetric = mf
					break
				}
			}

			require.NotNil(t, kubeMetric, "Kubernetes version metric should be present")
			require.Len(t, kubeMetric.GetMetric(), 1, "Should have exactly one metric value")

			metric := kubeMetric.GetMetric()[0]
			assert.Equal(t, tt.expectedValue, metric.GetGauge().GetValue())

			// Check labels
			labels := metric.GetLabel()
			assert.Len(t, labels, 5, "Should have 5 labels: current_version, latest_version, next_version, channel, upgrade_state")

			labelMap := make(map[string]string)
			for _, label := range labels {
				labelMap[label.GetName()] = label.GetValue()
			}

			assert.Equal(t, tt.report.Current, labelMap["current_version"])
			assert.Equal(t, tt.report.Latest, labelMap["latest_version"])
			assert.Equal(t, tt.expectedNext, labelMap["next_version"])
			assert.Equal(t, tt.report.Channel, labelMap["channel"])
			assert.Equal(t, tt.expectedState, labelMap["upgrade_state"])
		})
	}
}

func TestRegisterKubeVersion_MultipleChannels(t *testing.T) {
	registry := prometheus.NewRegistry()
	m := New(logrus.NewEntry(logrus.New()), registry, fakeK8sClient)

	// Register metrics for different channels
	m.RegisterKubeVersion(KubeVersionReport{
		IsLatest:     true,
		Current:      "v1.28.2",
		Latest:       "v1.28.2",
		Channel:      "stable",
		UpgradeState: "not_needed",
	})
	m.RegisterKubeVersion(KubeVersionReport{
		IsLatest:     false,
		Current:      "v1.28.2",
		Latest:       "v1.29.0-alpha.1",
		Next:         "v1.29.0-alpha.1",
		Channel:      "latest",
		UpgradeState: "verified",
	})

	// Gather metrics
	metricFamilies, err := registry.Gather()
	require.NoError(t, err)

	// Find the kubernetes version metric
	var kubeMetric *dto.MetricFamily
	for _, mf := range metricFamilies {
		if mf.GetName() == "version_checker_is_latest_kube_version" {
			kubeMetric = mf
			break
		}
	}

	require.NotNil(t, kubeMetric, "Kubernetes version metric should be present")
	require.Len(t, kubeMetric.GetMetric(), 2, "Should have exactly two metric values for different channels")

	// Check that both metrics are present
	channels := make(map[string]float64)
	for _, metric := range kubeMetric.GetMetric() {
		labelMap := make(map[string]string)
		for _, label := range metric.GetLabel() {
			labelMap[label.GetName()] = label.GetValue()
		}
		channels[labelMap["channel"]] = metric.GetGauge().GetValue()
	}

	assert.Equal(t, 1.0, channels["stable"], "Stable channel should be up to date")
	assert.Equal(t, 0.0, channels["latest"], "Latest channel should need update")
}

func TestRegisterKubeVersion_ReplacesStaleSeries(t *testing.T) {
	registry := prometheus.NewRegistry()
	m := New(logrus.NewEntry(logrus.New()), registry, fakeK8sClient)

	// First reconciliation recommends a verified next step.
	m.RegisterKubeVersion(KubeVersionReport{
		IsLatest:     false,
		Current:      "v1.27.1",
		Latest:       "v1.28.2",
		Next:         "v1.28.2",
		Channel:      "stable",
		UpgradeState: "verified",
	})

	// Second reconciliation on the same channel must replace, not add to, the
	// previous series even though the version labels changed.
	m.RegisterKubeVersion(KubeVersionReport{
		IsLatest:     true,
		Current:      "v1.28.2",
		Latest:       "v1.28.2",
		Next:         "",
		Channel:      "stable",
		UpgradeState: "not_needed",
	})

	metricFamilies, err := registry.Gather()
	require.NoError(t, err)

	var kubeMetric *dto.MetricFamily
	for _, mf := range metricFamilies {
		if mf.GetName() == "version_checker_is_latest_kube_version" {
			kubeMetric = mf
			break
		}
	}

	require.NotNil(t, kubeMetric)
	require.Len(t, kubeMetric.GetMetric(), 1, "Old series for the channel must be removed")

	metric := kubeMetric.GetMetric()[0]
	assert.Equal(t, 1.0, metric.GetGauge().GetValue())
}
