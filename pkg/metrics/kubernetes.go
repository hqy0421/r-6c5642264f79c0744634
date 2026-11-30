package metrics

import "github.com/prometheus/client_golang/prometheus"

// KubeVersionReport carries one cluster-version reconciliation result.
//
// Version strings preserve their original pre-release tags and build metadata
// as reported by the cluster and the release channel. NextVersion is empty
// when no upgrade is needed or the upgrade path could not be verified.
type KubeVersionReport struct {
	// IsLatest reports whether the cluster is at or ahead of the channel
	// latest, based on numeric core versions.
	IsLatest bool

	// Current is the cluster's reported version, unchanged.
	Current string

	// Latest is the latest version published on the configured channel.
	Latest string

	// Next is the next executable, policy-constrained upgrade version. It may
	// be empty when no upgrade is advised.
	Next string

	// Channel is the configured release channel.
	Channel string

	// UpgradeState describes the verified upgrade path: "verified",
	// "unverifiable" or "not_needed".
	UpgradeState string
}

// KubeVersionLabelNames are the labels exposed by the Kubernetes version
// gauge.
var KubeVersionLabelNames = []string{
	"current_version",
	"latest_version",
	"next_version",
	"channel",
	"upgrade_state",
}

func (m *Metrics) RegisterKubeVersion(report KubeVersionReport) {
	m.mu.Lock()
	defer m.mu.Unlock()

	isLatestF := 0.0
	if report.IsLatest {
		isLatestF = 1.0
	}

	// Remove the previous series for this channel first. Otherwise every
	// version change would leave behind a distinct Prometheus series due to the
	// version and upgrade-state labels.
	m.kubernetesVersion.DeletePartialMatch(prometheus.Labels{
		"channel": report.Channel,
	})

	m.kubernetesVersion.With(
		prometheus.Labels{
			"current_version": report.Current,
			"latest_version":  report.Latest,
			"next_version":    report.Next,
			"channel":         report.Channel,
			"upgrade_state":   report.UpgradeState,
		},
	).Set(isLatestF)
}
