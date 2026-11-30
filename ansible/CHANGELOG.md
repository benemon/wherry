# Changelog

## Unreleased

- The collection requires `benemon.nomad` 0.5.1 (nomadpy 0.4.0), whose `nomad_job` waits for the registration's deployment when its first evaluation cannot place every allocation, so a receiver roll no longer fails while Nomad finishes it.
- The `operator` role reads each pool's name from its terms file, so `wherry_operator_pools` items take `file` without `name`; rendered receiver records now include their structured item's `name`.

## 0.1.0

- Roles `operator`, `host`, `nomad`, `nomad_receiver`, `kubernetes`, `kubernetes_receiver`, `systemd` and `systemd_receiver`, each with `wherry_<role>_state: present` or `absent`; `absent` needs the role's own `wherry_<role>_confirm_absent: true`.
- Role arguments are `wherry_<role>_*`; shared values are collection variables (`wherry_version`, `wherry_tenant`, `wherry_<plugin>_plugin_version` and others) that the role defaults read.
