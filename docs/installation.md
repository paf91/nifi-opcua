# Installation, upgrade and rollback

Version **1.0.7** provides `io.github.paf91.nifi.opcua.ConsumeOPCUA` in bundle `io.github.paf91.nifi:nifi-opcua-nar:1.0.7`. For an existing flow, choose the procedure that matches the processor type.

- [Upgrade ConsumeOPCUA](#upgrade-consumeopcua) using NiFi's **Change version**.
- [Migrate SubscribeOpcUa](namespace-migration.md) by recreating the processor and its connections.

[Configuration reference](configuration.md) · [Troubleshooting](troubleshooting.md)

## Pick the artifact

Version 1.0.7

| Target | Artifact |
|---|---|
| NiFi 1.23.2 / Java 8 | `nifi-opcua-1.23.2-1.0.7.nar` |
| NiFi 2.12.0 / Java 21 | `nifi-opcua-2.12.0-1.0.7.nar` |

When obtaining a NAR from a Maven repository, select the artifact ID for the NiFi target. Both files report the same runtime `Nar-Id` to NiFi. [Maven artifacts](development.md#maven-artifacts)

Earlier version 1.0.4 (`SubscribeOpcUa`)

| Target | Artifact |
|---|---|
| NiFi 1.23.2 / Java 8 | `nifi-opcua-subscriber-1.23.2-1.0.4.nar` |
| NiFi 2.12.0 / Java 21 | `nifi-opcua-subscriber-2.12.0-1.0.4.nar` |

Build from the 1.0.7 source or obtain the corresponding NAR for your target. Check the SHA-256 against the accompanying checksum manifest. Keep the source commit and checksum with every deployment, especially when comparing snapshot builds with the same filename. Install the complete NAR.

## First installation using autoload

If `conf/nifi.properties` already contains, for example:

```properties
nifi.nar.library.directory=/opt/nifi/lib
nifi.nar.library.autoload.directory=/opt/nifi/extensions
nifi.nar.working.directory=/opt/nifi/work/nar/
```

copy the complete NAR into `/opt/nifi/extensions`. Stage it outside the watched directory, then move the completed file into place (use the same filesystem for an atomic rename). NiFi's service account needs read access and directory traversal permission.

Wait for NiFi to load the extension, refresh the browser, and search for **ConsumeOPCUA** in Add Processor for 1.0.7, or **SubscribeOpcUa** for 1.0.4. First-time autoload does not require restart. Do not put files into `work/nar`: it is managed by NiFi. Keep only one copy of each bundle's coordinates across all configured NAR library and autoload directories.

## Installation using a custom library

Create an administrator-owned directory, for example `/opt/nifi/custom-nars`, and add:

```properties
nifi.nar.library.directory.opcua=/opt/nifi/custom-nars
```

Keep the existing `nifi.nar.library.directory` property. During a maintenance window, stop NiFi, place the NAR in the custom directory, and restart using the same service manager/account used for the installation. Relative paths are resolved against NiFi home.

These mechanisms are documented in the [NiFi 1.23.2 administration guide](https://github.com/apache/nifi/blob/rel/nifi-1.23.2/nifi-docs/src/main/asciidoc/administration-guide.adoc#processor-locations).

## Before starting a subscription

- Supply the production endpoint, complete NodeIds, and separate production credentials.
- Provision client certificate/key and server trust material on the NiFi host or container.
- Grant the operator the restricted-component permissions for filesystem read/write.
- Connect `success` to a downstream processor; keep the source stopped until ready.
- Verify initial values, types, timestamps, quality and the absence of unexpected bulletins.
- Set downstream backpressure and monitor drops. A RUNNING state alone does not prove an OPC session is established.

## Upgrade

Moving from `SubscribeOpcUa` to `ConsumeOPCUA` changes both the stored processor type and the bundle artifact. Recreate the processors and connections using the [processor migration](namespace-migration.md).

### Upgrade ConsumeOPCUA

Use **Change version** when the installed processor is `ConsumeOPCUA` and its bundle is an earlier version of `io.github.paf91.nifi:nifi-opcua-nar`. If both NARs have the same bundle version, follow [Replacing a build with the same bundle coordinates](#replacing-a-build-with-the-same-bundle-coordinates).

Before upgrading, compare the SHA-256 checksum of the installed NAR across all cluster nodes. Resolve any differences before proceeding. Back up the installed NAR and the flow configuration for rollback.

1. Stop `ConsumeOPCUA` and confirm that the in-memory buffer has drained and pending commits have finished on every node. A version change can discard remaining notifications. Resolve any remaining data or explicitly accept the loss under your ingestion policy.
2. Install the matching `1.0.7` NAR alongside the previous NAR on every node. Use autoload or restart NiFi if using a custom library. Check that the new NAR has the same checksum on every node and both versions are loaded.
3. In the stopped processor's context menu, select **Change version**, choose **1.0.7**, and confirm the selected runtime bundle. Check properties, relationships and validation, then run **Verify**.
4. Start the processor and confirm fresh values and expected routing. Keep the previous NAR available for rollback. [NiFi component version instructions](https://nifi.apache.org/nifi-docs/user-guide.html#changing-component-versions)

When migrating from an older build that predates **Allow Unencrypted Password**, check Sign channels that offer only plaintext username tokens. The default password-protection setting rejects those tokens. On None/None, a supported encrypted token takes priority across all matching endpoints and requires server trust under Full or Certificate validation. [Password-protection migration checks](configuration.md#password-protection-migration)

### Upgrading the earlier processor to release 1.0.4

These steps apply to the earlier GitHub-aligned `SubscribeOpcUa` type and `nifi-opcua-subscriber-nar` artifact:

1. Record the installed NAR checksum, processor properties and flow configuration using your normal secure backup procedure.
2. Stop the source and drain pending data according to your ingestion policy. NiFi restart and processor version changes discard this processor's in-memory pending records.
3. Install release 1.0.4 alongside the previous version under its distinct filename. Install the matching NiFi target on every cluster node. Restart NiFi when using a custom library directory; a new bundle version can also use autoload.
4. On the stopped `SubscribeOpcUa`, use **Change version** and select **1.0.4**. Confirm bundle group `io.github.paf91.nifi`, artifact `nifi-opcua-subscriber-nar` and version `1.0.4`.
5. Check properties, relationships and validation, run Verify, then start and confirm fresh data. Once no components reference the previous bundle, remove its NAR during a maintenance restart.

**Server Certificate Validation** defaults to **Full**, preserving existing checks when upgrading from 1.0.1 or earlier. Review any deliberate change to Certificate or None before starting. See NiFi's [component version instructions](https://nifi.apache.org/nifi-docs/user-guide.html#changing-component-versions). Earlier private `ai.paf91.nifi` types need the processor migration instead.

## Replacing a build with the same bundle coordinates

Use this procedure to replace one build with another that has the same NiFi runtime bundle group, artifact and version. For example, use it for two snapshot builds that both identify as `io.github.paf91.nifi:nifi-opcua-nar:1.0.5-SNAPSHOT`. NiFi's **Change version** menu distinguishes bundles by their coordinates.

1. Record the installed NAR's SHA-256 and source commit, and back up the flow configuration and properties securely.
2. Stop the source. Confirm that its memory buffer drained successfully, resolve any remaining records, or explicitly decide to discard them before restarting NiFi.
3. Stop NiFi on every cluster node. Move the installed NAR outside every configured NAR library and autoload directory, and retain it as a backup.
4. Install exactly one copy of the replacement for those bundle coordinates across all scanned directories on each node. Use the same NAR bytes on every cluster node and retain the replacement's checksum and source commit.
5. Restart NiFi, check that the `ConsumeOPCUA` processors resolve, run Verify, then start and confirm fresh data.

Do not delete repositories or NiFi's working directories as a routine upgrade step. A restart loses any notifications still held in processor memory.

## Rollback

### Roll back ConsumeOPCUA

Stop and drain the `1.0.7` processor as described in [Upgrade ConsumeOPCUA](#upgrade-consumeopcua). On every node, compare the previous NAR's SHA-256 with the backup. If it differs, follow [Replacing a build with the same bundle coordinates](#replacing-a-build-with-the-same-bundle-coordinates) to restore the backup. If the previous NAR is missing, reinstall the backup. Confirm that both versions are loaded on every node before proceeding.

On the stopped processor, use **Change version** to select the previous bundle version. Check the saved properties and relationships, run **Verify**, then start the processor and confirm fresh values.

### Restore SubscribeOpcUa

A rollback from `ConsumeOPCUA` to `SubscribeOpcUa` requires the previous NAR and a compatible flow backup. First stop the new source and successfully drain its memory and downstream queues, or explicitly decide to discard their remaining data. [Migration rollback procedure](namespace-migration.md#rollback)

### Restore a build with the same bundle coordinates

For a rollback between builds with identical `nifi-opcua-nar` coordinates, use the maintenance replacement procedure above with the previous NAR. NiFi repositories and flow backups must remain consistent. Do not roll them back independently or delete caches and repositories to resolve a missing processor type. A NAR rollback does not restore notifications lost from memory.

## Cluster requirements

Deploy the same NAR bytes and certificate/trust paths on all eligible nodes. Install the NAR containing `ConsumeOPCUA` on every cluster node before adding that type to the flow. The source is restricted to the primary node. A new primary creates a fresh subscription; the old node's memory queue is not replicated. Confirm certificate identity and trust requirements with the OPC server administrator when provisioning multiple clients. Complete the [cluster acceptance checks](operations.md#cluster-acceptance) before production failover use.
