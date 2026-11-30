package controller

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/version"
	fakediscovery "k8s.io/client-go/discovery/fake"
	fakeclientset "k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	clienttesting "k8s.io/client-go/testing"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/jetstack/version-checker/pkg/metrics"
	"github.com/jetstack/version-checker/pkg/version/semver"
)

func newTestLoggerEntry() *logrus.Entry {
	logger := logrus.NewEntry(logrus.New())
	logger.Logger.SetOutput(io.Discard)
	return logger
}

// newChannelServer serves the given channel -> version map. Channels absent
// from the map return 404, matching upstream behaviour for a release that does
// not exist. statusOverrides can force any channel file to a different status.
func newChannelServer(t *testing.T, versions map[string]string, statusOverrides map[string]int) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		channel := r.URL.Path
		if len(channel) > 0 && channel[0] == '/' {
			channel = channel[1:]
		}
		if status, ok := statusOverrides[channel]; ok {
			w.WriteHeader(status)
			_, _ = w.Write([]byte(http.StatusText(status)))
			return
		}
		v, ok := versions[channel]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte("Not Found"))
			return
		}
		w.Header().Set("content-type", "text/plain")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(v))
	}))
}

type testHarness struct {
	scheduler *ClusterVersionScheduler
	client    *fakeclientset.Clientset
	registry  *prometheus.Registry
}

func newTestHarness(t *testing.T, currentVersion, channel string, maxSkew int, serverURL string) testHarness {
	t.Helper()

	fakeClient := fakeclientset.NewSimpleClientset()
	fakeDiscovery := fakeClient.Discovery().(*fakediscovery.FakeDiscovery)
	fakeDiscovery.FakedServerVersion = &version.Info{GitVersion: currentVersion}

	registry := prometheus.NewRegistry()
	kubeClient := fake.NewFakeClient()
	metricsInstance := metrics.New(newTestLoggerEntry(), registry, kubeClient)

	s := &ClusterVersionScheduler{
		client:   fakeClient,
		http:     http.DefaultClient,
		log:      newTestLoggerEntry(),
		metrics:  metricsInstance,
		interval: 5 * time.Minute,
		channel:  channel,
		maxSkew:  maxSkew,
		baseURL:  serverURL,
	}

	return testHarness{scheduler: s, client: fakeClient, registry: registry}
}

// gatherKubeMetricLabels reads back the single kube version series and its
// gauge value (stored under the "__value__" key as "0" or "1").
func gatherKubeMetricLabels(t *testing.T, registry *prometheus.Registry) map[string]string {
	t.Helper()

	metricFamilies, err := registry.Gather()
	require.NoError(t, err)

	for _, mf := range metricFamilies {
		if mf.GetName() != "version_checker_is_latest_kube_version" {
			continue
		}
		require.Len(t, mf.GetMetric(), 1, "expected exactly one kube version series")
		labels := make(map[string]string)
		for _, label := range mf.GetMetric()[0].GetLabel() {
			labels[label.GetName()] = label.GetValue()
		}
		if mf.GetMetric()[0].GetGauge().GetValue() == 1 {
			labels["__value__"] = "1"
		} else {
			labels["__value__"] = "0"
		}
		return labels
	}

	t.Fatal("version_checker_is_latest_kube_version metric not found")
	return nil
}

func assertNoKubeMetric(t *testing.T, registry *prometheus.Registry) {
	t.Helper()

	metricFamilies, err := registry.Gather()
	require.NoError(t, err)
	for _, mf := range metricFamilies {
		if mf.GetName() == "version_checker_is_latest_kube_version" {
			assert.Empty(t, mf.GetMetric(), "no kube version series should be registered on failure")
		}
	}
}

func TestNewKubeReconciler(t *testing.T) {
	logger := newTestLoggerEntry()

	kubeClient := fake.NewFakeClient()
	metricsInstance := metrics.New(logger, prometheus.NewRegistry(), kubeClient)

	config := &rest.Config{Host: "https://localhost:8080"}

	t.Run("with valid channel", func(t *testing.T) {
		reconciler := NewKubeReconciler(
			logger, config, metricsInstance, 5*time.Minute, "stable", 2,
		)

		assert.NotNil(t, reconciler)
		assert.Equal(t, 5*time.Minute, reconciler.interval)
		assert.Equal(t, "stable", reconciler.channel)
		assert.Equal(t, 2, reconciler.maxSkew)
		assert.Equal(t, metricsInstance, reconciler.metrics)
		assert.NotNil(t, reconciler.client)
	})

	t.Run("with empty channel", func(t *testing.T) {
		reconciler := NewKubeReconciler(
			logger, config, metricsInstance, 5*time.Minute, "", 1,
		)
		assert.Nil(t, reconciler, "Should return nil when channel is empty")
	})

	t.Run("with different valid channels", func(t *testing.T) {
		channels := []string{"stable", "latest", "latest-1.28", "latest-1.27", "latest-1.26"}

		for _, channel := range channels {
			t.Run(channel, func(t *testing.T) {
				reconciler := NewKubeReconciler(
					logger, config, metricsInstance, 5*time.Minute, channel, 1,
				)

				assert.NotNil(t, reconciler)
				assert.Equal(t, channel, reconciler.channel)
				assert.Equal(t, 1, reconciler.maxSkew)
			})
		}
	})

	t.Run("with non positive max skew defaults to one", func(t *testing.T) {
		reconciler := NewKubeReconciler(
			logger, config, metricsInstance, 5*time.Minute, "stable", 0,
		)

		assert.NotNil(t, reconciler)
		assert.Equal(t, 1, reconciler.maxSkew)
	})

	t.Run("with invalid channels", func(t *testing.T) {
		// The constructor accepts any non-empty channel; invalid channels fail
		// at fetch time via isValidKubernetesChannel.
		invalidChannels := []string{"rapid", "regular", "extended", "invalid-channel"}

		for _, channel := range invalidChannels {
			t.Run(channel, func(t *testing.T) {
				reconciler := NewKubeReconciler(
					logger, config, metricsInstance, 5*time.Minute, channel, 1,
				)

				assert.NotNil(t, reconciler)
				assert.Equal(t, channel, reconciler.channel)
			})
		}
	})
}

func TestFetchVersion(t *testing.T) {
	versions := map[string]string{
		"stable.txt":      "v1.29.2\n",
		"latest.txt":      "v1.30.0-alpha.1\n",
		"latest-1.28.txt": "v1.28.5\n",
		"stable-1.27.txt": "v1.27.9\n",
	}

	tests := []struct {
		name           string
		channel        string
		statusOverride int
		expectedResult string
		expectedError  bool
		expectNotFound bool
	}{
		{name: "stable channel", channel: "stable", expectedResult: "v1.29.2"},
		{name: "channel already has txt extension", channel: "stable.txt", expectedResult: "v1.29.2"},
		{name: "pre-release version preserved", channel: "latest", expectedResult: "v1.30.0-alpha.1"},
		{name: "pinned minor channel", channel: "latest-1.28", expectedResult: "v1.28.5"},
		{name: "missing channel file is not found error", channel: "stable-1.25", expectedError: true, expectNotFound: true},
		{name: "server error", channel: "stable", statusOverride: http.StatusInternalServerError, expectedError: true},
		{name: "invalid channel rejected", channel: "rapid", expectedError: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			overrides := map[string]int{}
			if tt.statusOverride != 0 {
				channel := tt.channel
				if channel != "rapid" && channel != "" && channel[len(channel)-4:] != ".txt" {
					channel += ".txt"
				}
				overrides[channel] = tt.statusOverride
			}
			server := newChannelServer(t, versions, overrides)
			defer server.Close()

			h := newTestHarness(t, "v1.28.0", "stable", 1, server.URL)

			result, err := h.scheduler.fetchVersion(tt.channel)
			if tt.expectedError {
				require.Error(t, err)
				if tt.expectNotFound {
					assert.ErrorIs(t, err, errChannelReleaseNotFound)
				}
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.expectedResult, result)
		})
	}
}

func TestClusterVersionScheduler_Reconcile(t *testing.T) {
	tests := []struct {
		name string

		currentVersion string
		channel        string
		maxSkew        int

		versions        map[string]string
		statusOverrides map[string]int
		discoveryError  bool

		expectedError bool

		expectedUpToDate bool
		expectedNext     string
		expectedState    UpgradePathStatus
		expectRawCurrent string
		expectRawLatest  string
	}{
		{
			name:             "cluster is up to date",
			currentVersion:   "v1.29.2",
			channel:          "stable",
			maxSkew:          1,
			versions:         map[string]string{"stable.txt": "v1.29.2"},
			expectedUpToDate: true,
			expectedState:    UpgradePathNotNeeded,
			expectRawCurrent: "v1.29.2",
			expectRawLatest:  "v1.29.2",
		},
		{
			name:           "single minor upgrade is the next executable version",
			currentVersion: "v1.28.3",
			channel:        "stable",
			maxSkew:        1,
			versions: map[string]string{
				"stable.txt":      "v1.29.2",
				"stable-1.29.txt": "v1.29.2",
			},
			expectedUpToDate: false,
			expectedNext:     "v1.29.2",
			expectedState:    UpgradePathVerified,
			expectRawCurrent: "v1.28.3",
			expectRawLatest:  "v1.29.2",
		},
		{
			name:           "multi minor gap is constrained by max skew",
			currentVersion: "v1.26.1",
			channel:        "stable",
			maxSkew:        1,
			versions: map[string]string{
				"stable.txt":      "v1.29.2",
				"stable-1.27.txt": "v1.27.10",
				"stable-1.28.txt": "v1.28.6",
				"stable-1.29.txt": "v1.29.2",
			},
			// Next step must be the intermediate 1.27, not the 1.29 channel latest.
			expectedUpToDate: false,
			expectedNext:     "v1.27.10",
			expectedState:    UpgradePathVerified,
			expectRawCurrent: "v1.26.1",
			expectRawLatest:  "v1.29.2",
		},
		{
			name:           "max skew two spans two minors at once",
			currentVersion: "v1.26.1",
			channel:        "stable",
			maxSkew:        2,
			versions: map[string]string{
				"stable.txt":      "v1.29.2",
				"stable-1.27.txt": "v1.27.10",
				"stable-1.28.txt": "v1.28.6",
				"stable-1.29.txt": "v1.29.2",
			},
			expectedUpToDate: false,
			expectedNext:     "v1.28.6",
			expectedState:    UpgradePathVerified,
			expectRawCurrent: "v1.26.1",
			expectRawLatest:  "v1.29.2",
		},
		{
			name:           "missing intermediate release is unverifiable",
			currentVersion: "v1.26.1",
			channel:        "stable",
			maxSkew:        2,
			versions: map[string]string{
				"stable.txt":      "v1.29.2",
				"stable-1.28.txt": "v1.28.6",
				"stable-1.29.txt": "v1.29.2",
				// stable-1.27 intentionally missing: the intermediate release
				// cannot be confirmed.
			},
			expectedUpToDate: false,
			expectedNext:     "",
			expectedState:    UpgradePathUnverifiable,
			expectRawCurrent: "v1.26.1",
			expectRawLatest:  "v1.29.2",
		},
		{
			name:           "target minor channel missing is unverifiable",
			currentVersion: "v1.28.3",
			channel:        "stable",
			maxSkew:        1,
			versions: map[string]string{
				"stable.txt": "v1.29.2",
				// stable-1.29 intentionally missing.
			},
			expectedUpToDate: false,
			expectedNext:     "",
			expectedState:    UpgradePathUnverifiable,
			expectRawCurrent: "v1.28.3",
			expectRawLatest:  "v1.29.2",
		},
		{
			name:           "transient intermediate failure returns error",
			currentVersion: "v1.26.1",
			channel:        "stable",
			maxSkew:        2,
			versions: map[string]string{
				"stable.txt":      "v1.29.2",
				"stable-1.27.txt": "v1.27.10",
				"stable-1.28.txt": "v1.28.6",
				"stable-1.29.txt": "v1.29.2",
			},
			statusOverrides: map[string]int{
				"stable-1.27.txt": http.StatusBadGateway,
			},
			expectedError:    true,
			expectedUpToDate: false,
		},
		{
			name:             "kubernetes api error",
			currentVersion:   "v1.29.2",
			channel:          "stable",
			maxSkew:          1,
			versions:         map[string]string{"stable.txt": "v1.29.2"},
			discoveryError:   true,
			expectedError:    true,
			expectedUpToDate: false,
		},
		{
			name:           "managed platform metadata is preserved in labels",
			currentVersion: "v1.26.15-gke.4901000",
			channel:        "stable",
			maxSkew:        1,
			versions: map[string]string{
				"stable.txt":      "v1.29.2",
				"stable-1.27.txt": "v1.27.10",
			},
			expectedUpToDate: false,
			expectedNext:     "v1.27.10",
			expectedState:    UpgradePathVerified,
			expectRawCurrent: "v1.26.15-gke.4901000",
			expectRawLatest:  "v1.29.2",
		},
		{
			name:           "pre-release target keeps original identifier",
			currentVersion: "v1.28.3",
			channel:        "latest",
			maxSkew:        1,
			versions: map[string]string{
				"latest.txt":      "v1.29.0-alpha.1",
				"latest-1.29.txt": "v1.29.0-alpha.1",
			},
			expectedUpToDate: false,
			expectedNext:     "v1.29.0-alpha.1",
			expectedState:    UpgradePathVerified,
			expectRawCurrent: "v1.28.3",
			expectRawLatest:  "v1.29.0-alpha.1",
		},
		{
			name:           "pinned channel caps next step at pinned minor",
			currentVersion: "v1.26.5",
			channel:        "stable-1.28",
			maxSkew:        2,
			versions: map[string]string{
				"stable-1.28.txt": "v1.28.6",
				"stable-1.27.txt": "v1.27.10",
			},
			expectedUpToDate: false,
			expectedNext:     "v1.28.6",
			expectedState:    UpgradePathVerified,
			expectRawCurrent: "v1.26.5",
			expectRawLatest:  "v1.28.6",
		},
		{
			name:           "pinned channel same minor patch upgrade",
			currentVersion: "v1.28.1",
			channel:        "latest-1.28",
			maxSkew:        1,
			versions: map[string]string{
				"latest-1.28.txt": "v1.28.5",
			},
			expectedUpToDate: false,
			expectedNext:     "v1.28.5",
			expectedState:    UpgradePathVerified,
			expectRawCurrent: "v1.28.1",
			expectRawLatest:  "v1.28.5",
		},
		{
			name:           "pinned channel missing intermediate is unverifiable",
			currentVersion: "v1.26.5",
			channel:        "stable-1.28",
			maxSkew:        2,
			versions: map[string]string{
				"stable-1.28.txt": "v1.28.6",
				// stable-1.27 missing.
			},
			expectedUpToDate: false,
			expectedNext:     "",
			expectedState:    UpgradePathUnverifiable,
			expectRawCurrent: "v1.26.5",
			expectRawLatest:  "v1.28.6",
		},
		{
			name:           "patch upgrade within current minor uses pinned family",
			currentVersion: "v1.28.1",
			channel:        "stable",
			maxSkew:        1,
			versions: map[string]string{
				"stable.txt":      "v1.28.6",
				"stable-1.28.txt": "v1.28.6",
			},
			expectedUpToDate: false,
			expectedNext:     "v1.28.6",
			expectedState:    UpgradePathVerified,
			expectRawCurrent: "v1.28.1",
			expectRawLatest:  "v1.28.6",
		},
		{
			// A missing configured channel is a read failure, not an
			// unverifiable path: there is no channel data to advise from.
			name:           "configured channel missing is a read failure",
			currentVersion: "v1.28.3",
			channel:        "stable",
			maxSkew:        1,
			versions: map[string]string{
				// stable.txt intentionally missing.
				"stable-1.29.txt": "v1.29.2",
			},
			expectedError:    true,
			expectedUpToDate: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := newChannelServer(t, tt.versions, tt.statusOverrides)
			defer server.Close()

			h := newTestHarness(t, tt.currentVersion, tt.channel, tt.maxSkew, server.URL)

			if tt.discoveryError {
				fakeDiscovery := h.client.Discovery().(*fakediscovery.FakeDiscovery)
				fakeDiscovery.PrependReactor("*", "*", func(action clienttesting.Action) (bool, runtime.Object, error) {
					return true, nil, assert.AnError
				})
			}

			err := h.scheduler.reconcile()
			if tt.expectedError {
				require.Error(t, err)
				assertNoKubeMetric(t, h.registry)
				return
			}
			require.NoError(t, err)

			require.NotNil(t, h.scheduler.lastRecommendation)
			rec := h.scheduler.lastRecommendation
			assert.Equal(t, tt.expectedUpToDate, rec.UpToDate)
			assert.Equal(t, tt.expectedState, rec.PathStatus)
			assert.Equal(t, tt.expectedNext, rec.NextVersion)
			assert.Equal(t, tt.expectRawCurrent, rec.CurrentVersion)
			assert.Equal(t, tt.expectRawLatest, rec.LatestVersion)
			assert.Equal(t, tt.channel, rec.Channel)

			// The metric labels expose the same data as the recommendation.
			labels := gatherKubeMetricLabels(t, h.registry)
			assert.Equal(t, tt.expectRawCurrent, labels["current_version"])
			assert.Equal(t, tt.expectRawLatest, labels["latest_version"])
			assert.Equal(t, tt.expectedNext, labels["next_version"])
			assert.Equal(t, tt.channel, labels["channel"])
			assert.Equal(t, string(tt.expectedState), labels["upgrade_state"])
			if tt.expectedUpToDate {
				assert.Equal(t, "1", labels["__value__"])
			} else {
				assert.Equal(t, "0", labels["__value__"])
			}
		})
	}
}

func TestReconcile_KeepsLastRecommendationOnReadFailure(t *testing.T) {
	versions := map[string]string{
		"stable.txt":      "v1.29.2",
		"stable-1.27.txt": "v1.27.10",
		"stable-1.28.txt": "v1.28.6",
		"stable-1.29.txt": "v1.29.2",
	}

	server := newChannelServer(t, versions, nil)
	defer server.Close()

	h := newTestHarness(t, "v1.26.1", "stable", 1, server.URL)

	// First successful reconciliation produces a verified recommendation.
	require.NoError(t, h.scheduler.reconcile())
	require.NotNil(t, h.scheduler.lastRecommendation)
	first := *h.scheduler.lastRecommendation
	require.Equal(t, UpgradePathVerified, first.PathStatus)
	require.Equal(t, "v1.27.10", first.NextVersion)

	// The first reconciliation also exposed its series through the metric.
	firstLabels := gatherKubeMetricLabels(t, h.registry)
	require.Equal(t, "v1.27.10", firstLabels["next_version"])

	// Break the channel endpoint with a transient server error.
	server.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
	})

	err := h.scheduler.reconcile()
	require.Error(t, err)

	// The previous recommendation must survive the failed read untouched.
	require.NotNil(t, h.scheduler.lastRecommendation)
	assert.Equal(t, first, *h.scheduler.lastRecommendation)

	// And the previously registered metric series must still be serving the
	// last valid advice rather than being cleared or overwritten.
	preservedLabels := gatherKubeMetricLabels(t, h.registry)
	assert.Equal(t, firstLabels, preservedLabels)
}

func TestClusterVersionScheduler_Start(t *testing.T) {
	t.Run("context cancellation stops scheduler", func(t *testing.T) {
		server := newChannelServer(t, map[string]string{"stable.txt": "v1.28.2"}, nil)
		defer server.Close()

		h := newTestHarness(t, "v1.28.2", "stable", 1, server.URL)
		h.scheduler.interval = 50 * time.Millisecond

		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()

		err := h.scheduler.Start(ctx)
		assert.NoError(t, err, "Start should complete without error when context is cancelled")
	})

	t.Run("nil reconciler handling", func(t *testing.T) {
		logger := newTestLoggerEntry()
		kubeClient := fake.NewFakeClient()
		metricsInstance := metrics.New(logger, prometheus.NewRegistry(), kubeClient)

		config := &rest.Config{Host: "https://localhost:8080"}

		reconciler := NewKubeReconciler(
			logger, config, metricsInstance, 5*time.Minute, "", 1,
		)
		assert.Nil(t, reconciler)
	})
}

func TestClusterVersionScheduler_runScheduler(t *testing.T) {
	server := newChannelServer(t, map[string]string{"stable.txt": "v1.28.2"}, nil)
	defer server.Close()

	h := newTestHarness(t, "v1.28.2", "stable", 1, server.URL)
	h.scheduler.interval = 30 * time.Millisecond

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	assert.NotPanics(t, func() {
		h.scheduler.runScheduler(ctx)
	}, "runScheduler should not panic")
}

func TestChannelValidation(t *testing.T) {
	tests := []struct {
		name    string
		channel string
		isValid bool
	}{
		{"stable channel", "stable", true},
		{"latest channel", "latest", true},
		{"latest-1.28", "latest-1.28", true},
		{"latest-1.27", "latest-1.27", true},
		{"latest-1.26", "latest-1.26", true},
		{"stable-1.28", "stable-1.28", true},
		{"completely invalid", "invalid-channel", false},
		{"empty channel", "", false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.isValid, isValidKubernetesChannel(tt.channel))
		})
	}
}

func TestChannelFamily(t *testing.T) {
	tests := []struct {
		channel string
		family  string
		minor   int64
		pinned  bool
	}{
		{channel: "stable", family: "stable", pinned: false},
		{channel: "latest", family: "latest", pinned: false},
		{channel: "latest-1.28", family: "latest", minor: 28, pinned: true},
		{channel: "stable-1.27", family: "stable", minor: 27, pinned: true},
	}

	for _, tt := range tests {
		t.Run(tt.channel, func(t *testing.T) {
			family, minor, pinned := channelFamily(tt.channel)
			assert.Equal(t, tt.family, family)
			assert.Equal(t, tt.minor, minor)
			assert.Equal(t, tt.pinned, pinned)
			if pinned {
				assert.Equal(t, tt.channel, minorChannelFile(family, minor))
			}
		})
	}
}

func TestCoreLessThanIgnoresMetadata(t *testing.T) {
	tests := []struct {
		name string
		a    string
		b    string
		less bool
	}{
		{"metadata ignored on current", "v1.28.2-gke.1034000", "v1.29.0", true},
		{"equal cores not less despite metadata", "v1.28.2-eks-abc", "v1.28.2", false},
		{"prerelease target compared by core only", "v1.28.2", "v1.29.0-alpha.1", true},
		{"patch ordering", "v1.28.1", "v1.28.6", true},
		{"ahead version", "v1.30.0", "v1.29.2", false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.less, coreLessThan(semver.Parse(tt.a), semver.Parse(tt.b)))
		})
	}
}
