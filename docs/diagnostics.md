# Connection diagnostics and health reports

NiFi **Verify** uses the configured endpoint, security/authentication and tag list to open a temporary session, resolve namespaces and create every monitored item. It then closes the connection. Results show advertised endpoints/token policies, selected endpoint, certificate expiry/SHA-256, namespace mapping and requested/revised publishing, sampling and queue settings.

A failed result starts with the `Stage` and the selected **Server Certificate Validation** mode, followed by the cause. For `Stage = Configuration`, check the processor settings. An unrecognized mode appears as `unavailable`. Connection details report the mode as `serverCertificateValidation`. Success with None does not establish the server's identity. Certificate omits hostname/IP matching. No mode automatically adds a discovered certificate to the trust list.

Verification can consume an extra server session and subscription, even if the processor is running. It takes a one-time snapshot of selected tag metadata during setup. It does not emit measurements, alter the running connection, or drain its buffer. Success confirms connection and monitored-item creation, not that every sensor currently has Good quality; some servers report read/access problems through subsequent data-change status codes. Inspect actual records as well.

The trust summary appears only in **Verify**. It names the selected Server Trust Source and reports whether Milo opened it, failed to open it, or skipped it for the validation mode or endpoint. It also indicates when setup never reached that step. For an opened source, the counts of trusted certificates, issuer certificates, trusted CRLs and issuer CRLs come from Milo's trust manager when available. For a path-building failure, compare the advertised server leaf's SHA-256 fingerprint with the one confirmed independently by the server administrator and check the trust anchor and intermediates. [Troubleshooting a certificate path](troubleshooting.md#server-certificate-path)

If **Verify** fails and Milo reports `trusted certificates = 0` for **PKI Directory**, the result directs you to place only approved trust anchors in `trusted/certs/`, one certificate per file. If Verify skipped the source or could not read the counts, the number of certificates in the source is unknown. With **JKS** or **PKCS12**, check the trusted entries in **Server Truststore File**.

When a PKI directory supplies certificates, Verify also checks for multiple PEM certificate headers. It checks the trusted and issuer certificate directories in directory mode and only the optional issuer directory in store mode. The check reads bounded file prefixes and flags partial coverage when it skips entries or reaches a limit. Use one certificate per file even when no advisory appears.

Set **Diagnostics Interval (seconds)** to a positive value to enable periodic health FlowFiles. The default is **0**, disabled. Connect `diagnostics` to your monitoring flow; it is automatically terminated by default so existing flows remain valid. Each report is a JSON object with `mime.type=application/json` and `opcua.type=diagnostics`. Measurement FlowFiles use the configured JSON Array or NDJSON format.

| Field | Meaning |
|---|---|
| observedAt | Local UTC report time |
| state | SUBSCRIBED, RECONNECTING, RETRYING or WAITING at the trigger; other lifecycle states are internal snapshots |
| connectionAttempts / successfulConnections | Processor-owned connection attempts and successful subscription setups |
| subscriptionRecreations | Successful setups after the first, including Stop/Start; not a count of every TCP reconnect |
| notificationsDropped | Cumulative local drops across all three [causes](troubleshooting.md#local-notification-drops), including drops logged at Stop |
| oversizedNotifications / encodingFailures | Subsets of `notificationsDropped` for records exceeding **Maximum Record Bytes** and other JSON encoding errors, respectively |
| serverDataLossEvents | Number of times the OPC UA client reported a gap in notifications. Each gap can affect multiple values. |
| serverQueueOverflowNotifications | Cumulative count of active data-change callbacks whose OPC UA StatusCode has DataValue InfoType and the Overflow bit set. Includes notifications of any severity, including those dropped locally. |
| lastFailure | Most recent connection failure, even if a later attempt succeeded |
| connection | Current attempt's setup metadata, activity and negotiated settings |
| buffer | Record/byte usage, capacity, peak bytes, reservation state, originating endpoint/security and retained size limits |
| buffer.oldestQueuedAgeMs | Monotonic age of the oldest locally queued record in whole milliseconds, including records pending commit. Null when the buffer is empty. |

After an outage, check `subscriptionRecreations` even if `serverDataLossEvents` is zero. A new subscription can start with the current value and miss earlier changes. A gap report alone cannot tell you whether the client had a session available to request a replay or whether the server still held the notifications.

An increase in `serverQueueOverflowNotifications` indicates overflow in the server's monitored-item queues. The number of lost values is unknown. If your monitoring flow validates an exact field set, update its schema to accept the new integer counter and the integer or null queue age.

Counters last for the processor instance and survive same-JVM Stop/Start; recreating the instance resets them. Connection activity counters/timestamps describe the current connection attempt. Buffer peak usage carries across connection retries and resets when Start initializes a new buffer after any retained records drain. Buffer bytes count serialized notification objects, including reserved records, but exclude FlowFile array punctuation and Java/Milo overhead. The report is captured before its accompanying measurements commit, so a reported reservation can already be committed when a downstream consumer reads the report.

The connection section distinguishes:

- `serverCertificateValidation`: configured Full, Certificate or None for this attempt; it does not imply a certificate was used on an unsecured endpoint.
- `tagMetadata.failure` gives the exception type for a setup metadata failure, followed by the symbolic OPC UA status when it is known. Value subscription can continue with unavailable metadata. The `tagMetadata` section is a setup snapshot.
- `sessionActive`: Milo's session activity, not a fresh round-trip probe.
- `lastKeepAliveReceivedAt`: a subscription keep-alive received locally; quiet subscriptions can still be healthy.
- `lastNotificationReceivedAt`: any data-change callback, including Bad/Uncertain or locally dropped records.
- `lastGoodValueReceivedAt`: a callback with Good status; this does not prove recent sampling at the source.
- `sessionActivations`: activations within this connection, including reactivation of the same session.
- `settingsMayBeStale` means Milo reported a session ID different from the first one seen by this connection. Its setup-time namespace and negotiated-settings snapshot may be stale. Numeric tags without cached metadata can continue through SDK transfer or recreation. For namespace-URI tags or selected cached metadata, the processor requests a new connection during initialization of the replacement session, before admitting its notifications. Verify captures a fresh independent snapshot.

A stable value need not produce repeated notifications. Neither an old source timestamp nor a missing new value alone proves disconnection. Use keep-alives, session state, quality, expected process behavior and elapsed time together. Timestamps measure local receipt unless explicitly named as source timestamps.

Reports are emitted only on a connected primary's NiFi trigger. Stop, standby or downstream backpressure can interrupt reporting. Monitor missing reports externally, even if the last report says SUBSCRIBED. Retry delays and slow connection operations can also delay emission. After a failed NiFi commit, the report is due again and the accompanying measurements remain queued.

Metadata is bounded to 50 advertised endpoints, 20 identity-token policies per endpoint, 128 namespace entries and 100 monitored-item details. Counts expose larger collections; `itemDetailsTruncated` marks truncated item detail. Strings are capped at 512 characters, and connection failure text at 4096 characters. Reports contain no sensor values, passwords, or private keys. Configured passwords are redacted before string truncation. Endpoint user information, query strings and fragments are removed. Tags, namespace URIs, endpoint paths and certificate identities remain operational metadata: route reports to an appropriate internal destination.

Certificate details from discovery may describe an untrusted server if connection setup fails or validation is None. A displayed fingerprint is diagnostic information, not an instruction to trust that certificate. Negotiated settings describe what the server accepted, not a guarantee that source acquisition follows that exact frequency.
