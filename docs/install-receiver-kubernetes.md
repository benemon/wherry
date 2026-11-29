# Receiver on Kubernetes and OpenShift

Run receiver `kubernetes-1` on your Kubernetes or OpenShift cluster.
The three receiver pages are alternatives.
Follow this one only if your receiver runs on Kubernetes or OpenShift.

## Before you start

- The working directory `wherry-prod/` from [Set up the operator](install-operator.md).
- On the operator machine: `git`, `make`, Podman or Docker with push access to a registry your cluster pulls from, and
  `kubectl` or `oc` signed in to the cluster.
- An agent image your cluster can pull, here `registry.example.com/claude-agent:1.0`, with Claude Code installed as
  `claude`. It must meet the [agent contract](configuration-receiver.md#agent-contract).

Use the Kubernetes release in the [plugin pairing](plugins.md#which-platform-do-you-use).

## Fit the steps to this guide

- The record uses pool `acme-agents` from Set up the operator.
  A pool is one trust and tenancy boundary; the platform is a label.
  `acme-agents` is that boundary here.
- This guide's broker uses a private CA. Install it where the receiver runs, or put its PEM in the receiver's
  local configuration as `ca_cert`, as [Broker and S3 trust](security.md#broker-and-s3-trust) describes.
- The steps copy the example `config.yaml` to `receivers/kubernetes-1.config.yaml`.
  Without this file, `apply --receiver` asks only for a source for each platform credential the profiles name, and
  writes nothing when there is none.
  [Receiver local configuration](configuration-receiver.md#receiver-local-configuration) describes the file and the
  defaults a receiver without one takes.

<!--@include: ./plugins/kubernetes/README.md#install-->

Next, [set up a host](install-host.md).
Its last step, `wherry host receivers`, shows the receiver as `live` from your laptop.
