package controller

import (
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/jetstack/version-checker/pkg/version/semver"
)

// UpgradePathStatus describes whether the recommended next upgrade step can
// be verified against the configured release channel.
type UpgradePathStatus string

const (
	// UpgradePathVerified means every minor release required to reach the next
	// upgrade step exists on the configured channel.
	UpgradePathVerified UpgradePathStatus = "verified"

	// UpgradePathUnverifiable means a newer version was observed but an
	// intermediate release required by the support policy could not be
	// confirmed on the channel, so no executable upgrade step can be advised.
	UpgradePathUnverifiable UpgradePathStatus = "unverifiable"

	// UpgradePathNotNeeded means the cluster is already at or ahead of the
	// latest version published on the channel.
	UpgradePathNotNeeded UpgradePathStatus = "not_needed"
)

// UpgradeRecommendation is the reconciler's actionable upgrade advice.
//
// Version strings are always preserved as reported by the cluster and the
// release channel, including pre-release tags and build metadata (for example
// "v1.28.2-gke.1034000" or "v1.29.0-alpha.1"), while every support-policy
// decision is made on numeric major.minor.patch components only.
type UpgradeRecommendation struct {
	// CurrentVersion is the cluster's reported GitVersion, unchanged.
	CurrentVersion string

	// LatestVersion is the latest version published on the configured channel.
	// It is the eventual upgrade target even when it spans several minors.
	LatestVersion string

	// NextVersion is the next executable upgrade step, constrained by the
	// configured support policy. It is empty when no upgrade is needed or when
	// the upgrade path cannot be verified.
	NextVersion string

	// Channel is the configured release channel the recommendation is based on.
	Channel string

	// PathStatus reports whether the path to NextVersion was verifiable on the
	// channel.
	PathStatus UpgradePathStatus

	// UpToDate is true when the cluster is at or ahead of the channel latest.
	UpToDate bool
}

// errChannelReleaseNotFound marks a channel file that does not exist (HTTP
// 404). It is distinct from transient read errors: a missing intermediate
// release means the upgrade path cannot be verified, whereas a transport or
// server failure must not replace the last good recommendation.
var errChannelReleaseNotFound = errors.New("release not found on channel")

// coreLessThan compares the numeric major.minor.patch components of two
// versions, ignoring any pre-release tag or build metadata.
func coreLessThan(a, b *semver.SemVer) bool {
	if a.Major() != b.Major() {
		return a.Major() < b.Major()
	}
	if a.Minor() != b.Minor() {
		return a.Minor() < b.Minor()
	}
	return a.Patch() < b.Patch()
}

// channelFamily splits a channel name into its family ("stable" or "latest")
// and, for pinned channels such as "latest-1.28", the pinned minor. The
// returned family is suitable for building per-minor channel files.
func channelFamily(channel string) (family string, pinnedMinor int64, pinned bool) {
	for _, candidate := range []string{"stable", "latest"} {
		prefix := candidate + "-1."
		if !strings.HasPrefix(channel, prefix) {
			continue
		}

		minor, err := strconv.ParseInt(strings.TrimPrefix(channel, prefix), 10, 64)
		if err != nil {
			break
		}
		return candidate, minor, true
	}

	return channel, 0, false
}

// minorChannelFile returns the channel file that publishes the latest patch
// for the given minor within the channel family.
func minorChannelFile(family string, minor int64) string {
	return fmt.Sprintf("%s-1.%d", family, minor)
}

// buildRecommendation combines the current cluster version, the latest
// version on the configured channel and the explicit support policy into an
// actionable recommendation.
//
// A nil error with UpgradePathUnverifiable means the data was read
// successfully but the channel does not confirm an intermediate release the
// policy requires. A non-nil error means a read failure; callers must keep the
// previous recommendation untouched in that case.
func (s *ClusterVersionScheduler) buildRecommendation(currentRaw, latestRaw string) (*UpgradeRecommendation, error) {
	current := semver.Parse(currentRaw)
	latest := semver.Parse(latestRaw)

	recommendation := &UpgradeRecommendation{
		CurrentVersion: currentRaw,
		LatestVersion:  latestRaw,
		Channel:        s.channel,
	}

	// Numeric core comparison keeps managed-platform metadata and pre-release
	// tags from affecting support-policy matching.
	if !coreLessThan(current, latest) {
		recommendation.UpToDate = true
		recommendation.PathStatus = UpgradePathNotNeeded
		return recommendation, nil
	}

	family, pinnedMinor, pinned := channelFamily(s.channel)

	// The next step may never jump more than maxSkew minors ahead, and may not
	// leave the configured channel: a pinned channel caps the step at the
	// pinned minor, otherwise the channel latest caps it.
	targetMinor := current.Minor() + int64(s.maxSkew)
	upperBound := latest.Minor()
	if pinned {
		upperBound = pinnedMinor
	}
	if targetMinor > upperBound {
		targetMinor = upperBound
	}

	// Every intermediate minor must have a published release on the channel
	// for the path to be verifiable. Only knowing that a newer version exists
	// is not enough to advise an executable upgrade.
	for minor := current.Minor() + 1; minor < targetMinor; minor++ {
		if _, err := s.fetchVersion(minorChannelFile(family, minor)); err != nil {
			if errors.Is(err, errChannelReleaseNotFound) {
				recommendation.PathStatus = UpgradePathUnverifiable
				return recommendation, nil
			}
			return nil, fmt.Errorf("verifying intermediate release 1.%d: %w", minor, err)
		}
	}

	// Resolve the actual next executable version: the latest patch of the
	// target minor on the channel. A pinned channel is itself that file.
	targetChannel := minorChannelFile(family, targetMinor)
	if pinned {
		targetChannel = s.channel
	}

	nextRaw, err := s.fetchVersion(targetChannel)
	if err != nil {
		if errors.Is(err, errChannelReleaseNotFound) {
			recommendation.PathStatus = UpgradePathUnverifiable
			return recommendation, nil
		}
		return nil, fmt.Errorf("fetching next version from channel %s: %w", targetChannel, err)
	}

	recommendation.NextVersion = nextRaw
	recommendation.PathStatus = UpgradePathVerified

	return recommendation, nil
}
