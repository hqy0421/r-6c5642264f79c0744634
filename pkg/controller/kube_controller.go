package controller

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/sirupsen/logrus"

	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"

	"github.com/hashicorp/go-retryablehttp"
	leveledlogger "github.com/jetstack/version-checker/pkg/leveledlogrus"
	"github.com/jetstack/version-checker/pkg/metrics"
)

const channelURLSuffix = "https://dl.k8s.io/release/"

type ClusterVersionScheduler struct {
	client   kubernetes.Interface
	http     *http.Client
	log      *logrus.Entry
	metrics  *metrics.Metrics
	interval time.Duration
	channel  string

	// maxSkew is the explicit support policy: the recommended next upgrade may
	// never jump more than this many minor versions ahead of the running
	// cluster.
	maxSkew int

	// lastRecommendation holds the most recent successfully built
	// recommendation. Read failures never replace it, so operators keep the
	// last valid upgrade advice while the channel is temporarily unreachable.
	lastRecommendation *UpgradeRecommendation

	// baseURL overrides the upstream release endpoint in tests; when empty the
	// official channelURLSuffix is used.
	baseURL string
}

func NewKubeReconciler(
	log *logrus.Entry,
	config *rest.Config,
	metrics *metrics.Metrics,
	interval time.Duration,
	channel string,
	maxSkew int,
) *ClusterVersionScheduler {
	// If no channel is specified, return nil to indicate disabled
	if channel == "" {
		log.Info("Kubernetes version checking disabled (no channel specified)")
		return nil
	}
	if maxSkew < 1 {
		log.WithField("kube-max-skew", maxSkew).
			Warn("kube-max-skew must be at least 1; defaulting to 1")
		maxSkew = 1
	}
	log = log.WithField("controller", "channel")

	httpClient := retryablehttp.NewClient()
	httpClient.RetryMax = 3
	httpClient.RetryWaitMin = 1 * time.Second
	httpClient.RetryWaitMax = 30 * time.Second
	httpClient.Logger = retryablehttp.LeveledLogger(&leveledlogger.Logger{Entry: log})

	return &ClusterVersionScheduler{
		log:      log.WithField("channel", channel),
		client:   kubernetes.NewForConfigOrDie(config),
		http:     httpClient.StandardClient(),
		interval: interval,
		metrics:  metrics,
		channel:  channel,
		maxSkew:  maxSkew,
	}
}

func (s *ClusterVersionScheduler) Start(ctx context.Context) error {
	go s.runScheduler(ctx)
	// Run an initial check on startup
	return s.reconcile()
}

func (s *ClusterVersionScheduler) runScheduler(ctx context.Context) {
	ticker := time.NewTicker(s.interval)
	defer ticker.Stop()

	s.log.WithField("interval", s.interval).WithField("channel", s.channel).
		Info("ClusterVersionScheduler started")

	for {
		select {
		case <-ctx.Done():
			s.log.Info("ClusterVersionScheduler stopping")
			return
		case <-ticker.C:
			if err := s.reconcile(); err != nil {
				s.log.Error(err, "Failed to reconcile cluster version")
			}
		}
	}
}

func (s *ClusterVersionScheduler) reconcile() error {
	// Get current cluster version
	current, err := s.client.Discovery().ServerVersion()
	if err != nil {
		// The cluster version itself could not be read: keep serving the last
		// valid recommendation rather than overwriting it with empty advice.
		return fmt.Errorf("getting cluster version: %w", err)
	}

	// Get latest version from specified channel
	latest, err := s.fetchVersion(s.channel)
	if err != nil {
		return fmt.Errorf("fetching latest version from channel %s: %w", s.channel, err)
	}

	recommendation, err := s.buildRecommendation(current.GitVersion, latest)
	if err != nil {
		// A read failure while verifying the upgrade path must not replace the
		// previous, still-valid recommendation.
		s.log.WithError(err).Warn("Failed to verify upgrade path; keeping last valid recommendation")
		return err
	}

	s.lastRecommendation = recommendation
	s.registerMetrics(recommendation)

	s.log.WithFields(logrus.Fields{
		"currentVersion": recommendation.CurrentVersion,
		"latestVersion":  recommendation.LatestVersion,
		"nextVersion":    recommendation.NextVersion,
		"pathStatus":     recommendation.PathStatus,
		"channel":        recommendation.Channel,
	}).Info("Cluster version check complete")

	return nil
}

// registerMetrics exposes the up-to-date gauge with both the eventual channel
// target and the policy-constrained, verified next upgrade step. Version
// labels keep their original pre-release tags and metadata.
func (s *ClusterVersionScheduler) registerMetrics(r *UpgradeRecommendation) {
	s.metrics.RegisterKubeVersion(
		metrics.KubeVersionReport{
			IsLatest:     r.UpToDate,
			Current:      r.CurrentVersion,
			Latest:       r.LatestVersion,
			Next:         r.NextVersion,
			Channel:      r.Channel,
			UpgradeState: string(r.PathStatus),
		},
	)
}

// fetchVersion reads the version published by a channel file. A missing
// channel file (HTTP 404) returns errChannelReleaseNotFound so callers can
// distinguish an unverifiable upgrade path from a transient read failure.
func (s *ClusterVersionScheduler) fetchVersion(channel string) (string, error) {
	// Validate the logical channel name so a pre-appended ".txt" suffix is
	// accepted the same way a bare channel name is.
	channel = strings.TrimSuffix(channel, ".txt")
	if !isValidKubernetesChannel(channel) {
		return "", fmt.Errorf("unsupported channel: %s. Valid channels: stable, latest, latest-1.xx", channel)
	}

	channel += ".txt"

	baseURL := s.baseURL
	if baseURL == "" {
		baseURL = channelURLSuffix
	}
	channelURL, err := url.JoinPath(baseURL, channel)
	if err != nil {
		return "", fmt.Errorf("failed to join channel URL: %w", err)
	}

	resp, err := s.http.Get(channelURL)
	if err != nil {
		return "", fmt.Errorf("failed to fetch from channel URL %s: %w", channelURL, err)
	}
	defer func() {
		_ = resp.Body.Close()
	}()

	if resp.StatusCode == http.StatusNotFound {
		return "", fmt.Errorf("%w: channel %s", errChannelReleaseNotFound, channel)
	}
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("unexpected status code %d when fetching channel %s", resp.StatusCode, channel)
	}
	if resp.Header.Get("content-type") != "text/plain" {
		return "", fmt.Errorf("unexpected content-type %s when fetching channel %s", resp.Header.Get("content-type"), channel)
	}

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", fmt.Errorf("failed to read response body: %w", err)
	}

	version := strings.TrimSpace(string(body))
	if version == "" {
		return "", fmt.Errorf("empty version received from channel %s", channel)
	}

	return version, nil
}

func isValidKubernetesChannel(channel string) bool {
	// Only allow official Kubernetes channels
	validChannels := []string{"stable", "latest"}

	// Allow latest-X.Y and stable-X.Y formats
	if strings.HasPrefix(channel, "latest-1.") || strings.HasPrefix(channel, "stable-1.") {
		return true
	}

	return slices.Contains(validChannels, channel)
}
