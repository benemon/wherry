# Receiver on systemd

Run receiver `systemd-1` as a systemd service on a Linux host.
The three receiver pages are alternatives.
Follow this one only if your receiver runs under systemd.

## Before you start

- The working directory `wherry-prod/` from [Set up the operator](install-operator.md).
- Claude Code installed as `claude` on the receiver host.
  The record below runs it as `/usr/local/bin/claude`.

Use the systemd release in the [plugin pairing](plugins.md#which-platform-do-you-use).

## Fit the steps to this guide

- The record uses pool `acme-agents` from Set up the operator.
  A pool is one trust and tenancy boundary; the platform is a label.
  `acme-agents` is that boundary here.
- This guide's broker uses a private CA. Install it where the receiver runs, or put its PEM in the receiver's
  local configuration as `ca_cert`, as [Broker and S3 trust](security.md#broker-and-s3-trust) describes.
- The steps install files from the operator machine on the receiver host: the receiver's bundle and its local
  configuration.
  Copy them over a channel you trust.
  The bundle holds the receiver's Kafka password.
- The steps copy the example `config.yaml` to `receivers/systemd-1.config.yaml`.
  Without this file, `apply --receiver` asks only for a source for each platform credential the profiles name, and
  writes nothing when there is none.
  [Receiver local configuration](configuration-receiver.md#receiver-local-configuration) describes the file and the
  defaults a receiver without one takes.

<!--@include: ./plugins/systemd/README.md#install-->

Next, [set up a host](install-host.md).
Its last step, `wherry host receivers`, shows the receiver as `live` from your laptop.
