# Operations

## Startup and shutdown

Scheduling prepares state without opening a session. A trigger opens the subscription. In a cluster, this requires the node to be connected and primary. A full outbound queue can delay initial connection and recovery. Observe successful data and bulletins, not only the NiFi RUNNING indicator.

During setup, the processor holds early notifications within the configured count and byte limits. It makes them available for delivery only after every configured monitored item succeeds and the processor takes ownership of the connection. A failed or cancelled setup discards that attempt's notifications.

Stop cancels startup and closes owned transports and PKI-directory watchers. Late callbacks from the old connection add no records. After active triggers finish, it attempts to commit already buffered records for up to **Stop Drain Timeout (ms)**, default **5000**. Set zero to stop without that attempt. Draining respects batch count/byte limits, downstream backpressure and current primary ownership. It stops at the first failure, interruption or deadline; it does not retry a failing repository indefinitely. A clean drain produces no pending-data warning. Otherwise the warning gives the count and reason, and Start drains the retained records before opening a new subscription.

During initial setup, Request Timeout bounds individual OPC operations, including session acquisition for NiFi 2 operation-limit reads and monitored-item creation. Optional tag metadata requests share one timeout budget. A large tag list can take longer than one Request Timeout to start. NiFi/JVM restart loses the memory queue.

During initial setup on NiFi 1, the processor reads the optional `MaxMonitoredItemsPerCall` limit. For a `Bad_ServiceUnsupported` or `Bad_UserAccessDenied` service fault, setup can continue only if the fault's nonzero request handle matches that Read. The processor then starts with up to 100 items per create request. Session failures, unmatched faults and other service faults stop setup. Creating monitored items still requires permission.

When a multi-item create call fails with `Bad_TooManyOperations` or `Bad_RequestTooLarge` during initial setup, both profiles halve the number of items in that request. They retain previously accepted items. NiFi 2 requires a matching service-rejection reply or a local `Bad_RequestTooLarge` serialization failure before any request bytes are written. It does not retry a disconnect or another unknown server outcome. On both profiles, a one-item rejection, timeout or `Bad_ResponseTooLarge` does not qualify. A later connection attempt follows Reconnect Delay. Milo manages recovery of established sessions separately.

After a reconnect, Milo can reactivate the session or transfer the subscription to a different session. Numeric tags without cached metadata can receive queued notifications after a successful transfer. For namespace-URI tags or selected cached metadata, the processor requests a new connection during initialization of the replacement session, before admitting its notifications. Values already in the local buffer keep their original tag and metadata. Failed transfer, bad status and watchdog events request recovery. The server can repeat current values when a subscription is recreated.

## Certificate and truststore rotation

Client identity and JKS/PKCS12 truststore files load when the processor creates a new connection. An ordinary Milo reconnect can reuse the existing connection and does not guarantee a reload. Use this procedure for predictable rotation:

1. Stop the source and confirm NiFi has finished stopping it. Confirm that the memory buffer drained, or retain the remaining records under the existing in-memory delivery contract.
2. Stage the new identity/trust files on every eligible cluster node, preserve service-account access and atomically replace the configured files. Configure any changed store password, private-key password or alias in NiFi.
3. Run Verify against the new configuration. It opens a temporary session and subscription, so allow for an additional server session. Confirm that the server administrator trusts the new client certificate and that NiFi trusts the new server identity.
4. Start and confirm fresh delivery. Retained records drain with their original metadata before a new subscription opens.

The processor reads store files without changing them. In JKS/PKCS12 server-trust mode, PKI Directory supplies issuer certificates and CRLs only; its `trusted/certs/` files are ignored. Follow the target-specific issuer paths in the [configuration reference](configuration.md#server-trust-sources). A missing required CRL still causes validation failure. Keep store and key passwords separate when their protection differs, and use sensitive parameters for both.

## Monitoring

Monitor NiFi bulletins, logs and counters. Backpressure can delay reporting until the processor runs again.

- On a trigger, the processor groups any unreported local drops into one error with the total and [counts by cause](troubleshooting.md#local-notification-drops). It adds this total to `OPC UA notifications dropped` regardless of **Diagnostics Interval (seconds)**. Stop logs only unreported drops as `before stop` without adding them to this NiFi counter.
- `OPC UA server data loss events` counts gaps reported by the OPC UA client. If the count rises, check the client session and the server's ability to replay notifications. See [connection diagnostics](diagnostics.md).

Use each record's `quality` and `statusCode` to assess sensor quality after the connection succeeds.

Watch outbound queue size, source and receipt timestamps, process heap/native memory, certificate expiry and OPC server session limits. Source clocks and NiFi clocks must be synchronized before using timestamp differences as latency measurements.

Use **Verify** for connection diagnostics and enable **Diagnostics Interval (seconds)** for periodic reports on the `diagnostics` relationship. Reports distinguish keep-alives from data changes and include buffer usage, certificate expiry and negotiated settings. Watch `buffer.oldestQueuedAgeMs` for a growing delivery backlog, including records pending commit. A rise in `serverQueueOverflowNotifications` means the server flagged monitored-item queue overflow. The count measures flagged notifications, and the number of lost values is unknown. [Health report fields](diagnostics.md)

## Capacity planning

Let R be the incoming notification rate, D the blocked duration and B the typical encoded record size. A rough buffer requirement is `R × D` records, consuming at least `R × D × B` bytes plus Java objects, queued batch references, Milo and transport overhead. This is a sizing estimate, not a throughput claim.

Local capacity is bounded by both record count and serialized bytes, including pending commits. Full buffers reject before encoding; the remaining byte capacity also bounds temporary encoding output. A separate record-size limit bounds individual JSON records. The FlowFile byte limit applies to framed measurement output, including the combined size of runs that share a commit. ExtensionObject bodies and modern matrices stream through these checks without full display-string or nested-array expansion. These are not whole-process memory limits: decoded server values, Milo buffers and temporary Java allocations still consume memory. Server-side item queues and the local buffer solve different problems. Increasing either does not provide historical recovery or durable storage. Measure with representative values, tag counts, change rates and outages before choosing limits.

Cancellation and transport cleanup do not wait for value encoding or content-repository writes. NiFi still waits for an active `onTrigger` invocation to finish before declaring the processor stopped, so a stalled repository can leave it stopping even after its OPC UA connection has closed. Request Timeout bounds OPC operations, not NiFi storage operations or total shutdown time.

Stop-time repository work runs in at most one dedicated daemon worker per processor. Expiry interrupts that worker and ends the lifecycle wait; repeated Stop/Start cannot create additional workers while it remains blocked. Java cannot forcibly stop uninterruptible I/O. If a timed-out write eventually returns, the worker rolls back instead of starting a commit. If a commit was already submitted, its callback alone acknowledges or releases the batch, including after Stop/Start. That batch remains reserved until its actual outcome is known. The timeout bounds this processor's extra drain wait, not the entire NiFi shutdown, garbage-collection pauses, or already-running repository calls.

## Cluster acceptance

Before enabling production failover:

1. Install identical NARs and appropriate certificate/trust material on both nodes.
2. Confirm only the connected primary has an active subscription.
3. Revoke the primary role during normal operation and during connection setup.
4. Confirm the old connection closes, late callbacks from it add no records, and the new primary produces fresh values.
5. Repeat with downstream backpressure, server outage and pending commits.
6. Confirm the destination's policy for old-node buffered records, duplicate initial values and missing intervals.

Unit tests model role changes through NiFi mocks. The disposable acceptance harness also exercises a real two-node NiFi 1.23.2 cluster: primary shutdown, election, fresh delivery on the survivor, old-primary rejoin and single-subscription ownership. The [validation record](validation.md) identifies the tested artifacts and measured limits. This does not cover every step above: role revocation during connection setup, asymmetric network partitions, coordinator/ZooKeeper failures, NiFi 2 clustering and production OPC server limits still require deployment-level validation.
