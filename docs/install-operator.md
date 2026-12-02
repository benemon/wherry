# Set up the operator

Set up the operator's working directory, then create pool `acme-agents`, tenant `acme` and host `laptop`.
You work on the operator machine throughout this page.

## Before you start

On the operator machine:

- The `wherry` CLI, as [Install the wherry CLI](install-cli.md) shows.
- A Kafka cluster that meets the [Kafka prerequisites](operations-operator.md#prepare-kafka), with a super user's
  SCRAM credential. This guide calls it `kafka-admin`. If its credential is SCRAM-SHA-256 only, as on some hosted
  services, add `--super-user-mechanism SCRAM-SHA-256` to `wherry operator init`. On Strimzi, set the
  [ignored-users pattern](operations-operator.md#strimzi) first.

## 1. Create the working directory

Your broker's certificate chains to a CA this machine trusts: a public one, or a private one installed in the
machine's trust store or given to `operator init` as `--ca-cert @ca.pem`, as
[Broker and S3 trust](security.md#broker-and-s3-trust) describes.

Initialise the working directory `wherry-prod`; `operator init` creates it. It asks for the super user's password and
masks what you type:

```sh
wherry operator init --dir wherry-prod --broker kafka.example.com:9093 \
  --super-user kafka-admin
cd wherry-prod
```

Or pipe the password from a password manager, with `@-` as the password:

```sh
op read "op://Infra/kafka-admin/password" | wherry operator init --dir wherry-prod \
  --broker kafka.example.com:9093 \
  --super-user kafka-admin --super-user-password @-
cd wherry-prod
```

`operator init` creates the principal `wherry.operator` and grants it what wherry needs.
In both forms it writes the super user's password to no file and keeps no copy of it.
Every later `wherry operator` command in this directory connects as `wherry.operator`.

It prints `principal=wherry.operator created` and the path of `operator.password`.

The broker address goes into every bundle, so use one your laptop and the receiver can reach.

## 2. Create the pool

Create `pools/acme-agents.yaml`, and its `pools` directory, with the pool's name and terms:

```yaml
name: acme-agents
agents:
  - name: claude-code
default_agent: claude-code
delivery_limit: 5
lock_duration: 15s
```

The pool runs one agent, `claude-code`.
Each host of the pool gets the default quotas, `1048576` bytes per second and `10` percent of broker request time.
The name is a [catalog id](configuration-operator.md#catalog-agents), so the agent lists no model credential.
Applying the pool adds the credential named `claude-code-oauth-token`.
Its target is the variable `CLAUDE_CODE_OAUTH_TOKEN`, which Claude Code reads.
Your laptop supplies its value on [Set up a host](install-host.md).

Apply the terms:

```sh
wherry operator apply --pool pools/acme-agents.yaml
```

It prints `pool=acme-agents created`.

[Pool terms](configuration-operator.md#pool-terms) explains every field. Re-applying a pool file that leaves out
`producer_byte_rate` and `request_percentage` resets them to the defaults.

## 3. Add the tenant and give it the pool

```sh
wherry operator add --tenant acme
wherry operator allow --tenant acme --pool acme-agents
```

They print `tenant=acme created` and `tenant=acme pool=acme-agents allowed`.

## 4. Add your laptop

```sh
wherry operator add --tenant acme --host laptop
```

It writes your laptop's bundle and prints its path:

```text
tenant=acme host=laptop created
  bundle: bundles/hosts/acme/laptop.bundle
  next: wherry host init laptop.bundle (on the host)
```

> [!IMPORTANT]
> Hand-off: copy `bundles/hosts/acme/laptop.bundle` to your laptop's home directory, over a channel you trust. The
> bundle holds the laptop's Kafka password.

## Check that it worked

```sh
wherry operator list tenants
```

The output lists the tenant, its pool and its host:

```text
TENANT  POOLS        HOSTS
acme    acme-agents  laptop
```

Next, run the receiver on one platform: [Nomad](install-receiver-nomad.md),
[Kubernetes and OpenShift](install-receiver-kubernetes.md) or [systemd](install-receiver-systemd.md).
