# nats.dart Parity Gaps vs nats.go

Audit date: 2026-02-05

## Completed (Verified)

*   **Core Client**: Auth, TLS, Headers, Req/Rep, Runtime Handlers, Introspection (Client IP, ID, TLS State, ServerId, ServerName, ServerVersion, ClusterName), `statusStream`, reconnect logic, drain, WebSocket transport, `isDraining`, `forceReconnect()`.
*   **Consumers**: `OrderedConsumer`, Pull/Push, Heartbeats, `unpinConsumer`, `Fetch`/`Consume`/`Next`/`Messages`, `ConsumeContext.drain()`/`closed`.
*   **Microservices**: Service/Group/Endpoint topology & monitoring (PING/INFO/STATS verbs).
*   **ObjectStore**: Placement, Compression, Metadata, Validations, Links (`addLink`/`addBucketLink`), `updateMeta`, `seal`, streaming put/get, `watch`, digest verification on retrieval, `update()`/`createOrUpdate()` manager methods.
*   **KeyValue**: Placement, Mirror, Sources, Compression, Metadata, Validations, Lazy Key Listing (`listKeys`), `watchAll`, `watchFiltered`, `purgeDeletes`, `resumeFromRevision` on watch methods.
*   **Stream Interface**: `JsStream` wrapper (`js.stream(name)`) with purge, get msg, delete msg, consumer management.
*   **SecureDeleteMsg**: Implemented.
*   **JetStream Config Types**: All core enums (RetentionPolicy, DiscardPolicy, StorageType, DeliverPolicy, AckPolicy, ReplayPolicy, PriorityPolicy, StoreCompression). StreamConfig (including v2.11+ fields: `allowMsgTTL`, `subjectDeleteMarkerTTL`, `discardNewPerSubject`, `allowMsgCounter`, `allowAtomicPublish`, `allowMsgSchedules`), ConsumerConfig, StreamSource (with plural `subjectTransforms`), Placement, ExternalStream, SubjectTransform, RePublish, StreamConsumerLimits, PriorityGroupState. AccountInfo with AccountLimits, AccountApiStats (with `level`/`inflight`), Tier, reserved memory/storage.
*   **StreamInfo**: Full cluster/mirror/sources support via `ClusterInfo` (with `raftGroup`, `leaderSince`, `replicas`/`PeerInfo`), `StreamSourceInfo`.
*   **StreamState**: Extended with `numDeleted`, `numSubjects`, `deleted`, `subjects`.
*   **PubAck**: `value` field.
*   **Publish Enhancements**: Async publish with `PubAckFuture`, `MsgErrHandler` callback, publish retry on `ErrNoResponders` (configurable attempts/delay), ack timeout configuration.
*   **JetStream Domain Support**: `JetStream.withDomain()` factory, `domain` getter.
*   **ClientTrace**: Request/response API tracing via `ClientTrace` class threaded through `StreamManager`.
*   **SubStatus**: `SubStatus` enum (`active`, `draining`, `closed`, `slowConsumer`) and `statusChanged` stream on `Subscription`.

## Not Implemented (Legacy / N/A / Low Value)

| # | Item | Status | Notes |
|---|------|--------|-------|
| 1 | `Barrier()` | N/A | Message ordering guarantee callback. Rarely used. |
| 2 | `Buffered()` | N/A | Dart `Socket` handles buffering internally. |
| 3 | `SkipHostLookup` | N/A | Dart `Socket.connect` resolves hostname; custom DNS out of scope. |
| 4 | `EncodedConn` | N/A | Go-specific pattern. Dart uses `dart:convert`. |
| 5 | `NetChan` | N/A | Legacy feature. |
| 6 | `SubscribeSync`/`ChanSubscribe` | N/A | Go sync/channel patterns; Dart uses `Stream<Msg>` natively. |
| 7 | `Msg.Size()`/`Msg.Equal()` | Low | Trivially implementable; not needed yet. |
| 8 | `Template` (StreamConfig) | N/A | Deprecated in Go. |
| 9 | `Encoders` package | N/A | Dart uses `dart:convert` and custom codecs. |

---

## Remaining Low Priority Gaps

### Config Fields
| Type | Field | Purpose |
|------|-------|---------|
| `StreamConfig` | `PersistMode` | Async/sync persistence mode |

### Lister Interfaces
Go uses channel-based `StreamInfoLister`, `StreamNameLister`, `ConsumerInfoLister`, `ConsumerNameLister` for streaming pagination. Dart eagerly loads `List<>`. Fine for typical scale but not memory-optimal for very large deployments.

### Functional Option Patterns
Go uses `PublishOpt`, `FetchOpt`, `PullConsumeOpt`, `WatchOpt`, `GetMsgOpt`, `StreamInfoOpt`, `StreamPurgeOpt` as functional options. Dart uses named parameters or option classes. Functionally equivalent in most cases, but some advanced options (e.g., `FetchHeartbeat`, `PullExpiry`, `StreamInfoOpt.DeletedDetails`) have no Dart counterpart.

---

## Design Deviations (Intentional)

These are not gaps but deliberate Dart-idiomatic differences:

| Go Pattern | Dart Pattern | Rationale |
|-----------|-------------|-----------|
| `(result, error)` tuple returns | `Future<T>` with exceptions | Dart async/error idiom |
| `context.Context` on every call | Implicit via `Future` timeouts | Dart has no context propagation convention |
| Channel-based listers (`<-chan`) | `List<>` or `Stream<>` | Dart stream model |
| `MsgHandler` callback + `ConsumeContext` | `Stream<Msg>` or callback + `ConsumeContext` | Dart reactive streams |
| `Handler` interface + `HandlerFunc` | `typedef ServiceHandler` | Dart first-class functions |
| `RespondOpt` functional options | Named parameters (`{headers:}`) | Dart named params |
| Sync/Async subscription variants | All subscriptions are `Stream<Msg>` | Single async model in Dart |
| `Header` type alias for `http.Header` | `Map<String, List<String>>` | No http.Header equivalent needed |
