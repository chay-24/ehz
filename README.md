<div align="center">

<img src="assets/logo.svg" alt="ehz logo" width="160">

# event-horizon - Strimzi Kafka CLI for OpenShift

[![CI](https://github.com/chay-24/ehz/actions/workflows/ci.yml/badge.svg)](https://github.com/chay-24/ehz/actions/workflows/ci.yml)
[![Go Reference](https://pkg.go.dev/badge/github.com/chay-24/ehz.svg)](https://pkg.go.dev/github.com/chay-24/ehz)
[![Release](https://img.shields.io/github/v/release/chay-24/ehz)](https://github.com/chay-24/ehz/releases/latest)
[![License](https://img.shields.io/github/license/chay-24/ehz)](LICENSE.md)
[![Go Version](https://img.shields.io/github/go-mod/go-version/chay-24/ehz)](go.mod)
[![GitHub stars](https://img.shields.io/github/stars/chay-24/ehz?style=social)](https://github.com/chay-24/ehz/stargazers)

*Where events become observable!*

`ehz` is the CLI for inspecting Strimzi Kafka messages. Tail topics, search for a specific message, and list topics.

</div>

## Install

### Homebrew

```sh
brew tap chay-24/tap && `brew trust --tap chay-24/tap`
brew install chay-24/tap/ehz
```

Upgrade later with `brew upgrade ehz`.

### Download

Download the binary for your platform ([all releases](https://github.com/chay-24/ehz/releases/latest)):

```sh
curl -sL https://github.com/chay-24/ehz/releases/download/v1.2.0/ehz_1.2.0_linux_amd64.tar.gz | tar xz
sudo mv ehz /usr/local/bin/
```

Swap `linux_amd64` for `linux_arm64`, `darwin_amd64`, or `darwin_arm64` as needed.

### From source

Requires Go (see [go.mod](go.mod) for the version):

```sh
git clone https://github.com/chay-24/ehz.git
cd ehz/
go build -o ehz .
```

## Configure

Add an environment and make it active:

```sh
ehz use env dev \
  --cluster https://api.dev.openshift.example.com:6443 \
  --namespace kafka-develop
```

Switch between existing environments with `ehz use env <name>`, and list them
with `ehz get envs`.

Settings are stored in `~/.ehz/config.yaml`, which you can also edit by hand:

```yaml
current: dev
environments:
  dev:
    cluster: https://api.dev.openshift.example.com:6443
    namespace: kafka-develop
  prod:
    cluster: https://api.prod.openshift.example.com:6443
    namespace: kafka-prod
```

You must already be logged in via `oc login` to each cluster URL.

## Commands
| Command | What it does |
| --- | --- |
| `ehz get topics` | List topics with partition & replication counts |
| `ehz get brokers` | List Kafka clusters and broker pods in the active namespace |
| `ehz get groups` | List consumer groups and their state |
| `ehz get groups -t <topic>` | List the consumer groups reading a topic, with their lag on it |
| `ehz get envs` | Show configured environments |
| `ehz describe topic <name>` | Per-partition offsets, replicas, ISR, config |
| `ehz describe group <name>` | Per-partition committed offsets, lag, and which member owns each partition (add `-t <topic>` for one topic) |
| `ehz tree [cluster]` | Strimzi resource dependency tree |
| `ehz consume topic <name>` | Stream messages from a topic |
| `ehz find topic <name> -w <expr>` | Scan from beginning for the first matching message |
| `ehz use env <name>` | Switch the active environment (add `--cluster`/`--namespace` to create or update it) |

All listing/describing commands accept `-o json` for machine output.

## Filtering message (`-w` / `--where`)

`consume` and `find` accept a comma-separated filter expression that runs against JSON message bodies.
Dot notation traverses nested fields.

```sh
ehz consume topic orders -w "status=FAILED"
ehz consume topic orders -w "meta.source=payments,status~=err"
ehz find topic orders -w "orderId=ae26ed07-f709-4688-8c10-b4e56"
```

Operators: `=` exact match, `~=` substring match.
