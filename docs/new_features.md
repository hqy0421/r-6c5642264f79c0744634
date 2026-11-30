# Kubernetes Version Monitoring

version-checker now includes built-in Kubernetes cluster version monitoring capabilities. This feature automatically compares your cluster's current Kubernetes version against the latest available versions from official Kubernetes release channels.

### How It Works

The Kubernetes version checker:
- Fetches the current cluster version using the Kubernetes Discovery API
- Fetches the latest version from the configured Kubernetes release channel (using official `https://dl.k8s.io/release/` endpoints) — this remains the eventual upgrade target
- Combines the current version with an explicit support policy (`--kube-max-skew`) to determine the **next executable upgrade version**, instead of only reporting the channel latest
- Verifies every intermediate release required by the policy against the channel. If an intermediate release cannot be confirmed, the path is reported as unverifiable rather than suggesting an upgrade that may not be possible
- Preserves original version identifiers, including pre-release tags and platform metadata (for example `v1.28.2-gke.1` or `v1.29.0-alpha.1`); only the numeric major.minor.patch components are used for support-policy matching
- Exposes the comparison as Prometheus metrics for monitoring and alerting
- Keeps the last valid recommendation when a read fails; transient network or server errors never overwrite it

### Configuration

You can configure the Kubernetes version checking behavior using the following CLI flags:

- `--kube-channel`: Specifies which Kubernetes release channel to check against (default: `"stable"`)
  - Examples: `stable`, `latest`, `stable-1.28`, `latest-1.29`
- `--kube-interval`: How often to check for Kubernetes version updates (default: same as `--cache-sync-period`, 5 hours)
- `--kube-max-skew`: Maximum number of minor versions the recommended next upgrade may jump ahead of the running cluster (default: `1`).
  - A cluster on `v1.26.x` with `stable` reporting `v1.29.x` and `--kube-max-skew=1` is advised to upgrade to the latest `v1.27.x` patch first, even though `v1.29.x` is still reported as the channel's latest version.
  - Intermediate minor releases are confirmed on the channel. If, for example, a `1.27` channel file does not exist, the path is reported as `unverifiable` and no next version is advised.

### Metrics

The Kubernetes version monitoring exposes the following Prometheus metric:

```
version_checker_is_latest_kube_version{
  current_version="v1.26.15-gke.4901000",
  latest_version="v1.29.2",
  next_version="v1.27.10",
  channel="stable",
  upgrade_state="verified"} 0
```

- Labels:
  - `current_version`: cluster version as reported, including metadata or pre-release tags
  - `latest_version`: latest version on the configured channel (the eventual target)
  - `next_version`: policy-constrained next executable upgrade version; empty for `not_needed` and `unverifiable` states
  - `channel`: configured release channel
  - `upgrade_state`: `not_needed`, `verified`, or `unverifiable`
- Value `1`: Cluster is running at or ahead of the latest version from the specified channel
- Value `0`: Cluster is not running the latest version; inspect `next_version` and `upgrade_state` for the actionable step

### Supported Channels

version-checker uses official Kubernetes release channels:

- `stable` - Latest stable Kubernetes release (recommended)
- `latest` - Latest Kubernetes release (including pre-releases)
- `latest-1.28` - Latest patch for Kubernetes 1.28.x
- `latest-1.27` - Latest patch for Kubernetes 1.27.x

Per-minor channels (`stable-1.27`, `latest-1.29`, ...) are also queried automatically when verifying multi-minor upgrade paths.

### Examples

```bash
# Check against latest stable Kubernetes
version-checker --kube-channel=stable

# Check against latest Kubernetes (including alpha/beta)
version-checker --kube-channel=latest

# Check against latest 1.28.x patch
version-checker --kube-channel=latest-1.28

# Allow upgrades to skip at most two minor versions per step
version-checker --kube-channel=stable --kube-max-skew=2

# Monitor against a specific version channel with custom interval
version-checker --kube-channel=stable-1.28 --kube-interval=1h
```

### Managed Kubernetes Support

Works with all managed Kubernetes services:
- **Amazon EKS**: Compares `v1.28.2-eks-abc123` against upstream `v1.28.2` while keeping `v1.28.2-eks-abc123` in the `current_version` label
- **Google GKE**: Compares `v1.28.2-gke.1034000` against upstream `v1.28.2` while keeping `v1.28.2-gke.1034000` in the `current_version` label
- **Azure AKS**: Compares `v1.28.2-aks-xyz789` against upstream `v1.28.2` while keeping the original identifier in the label
