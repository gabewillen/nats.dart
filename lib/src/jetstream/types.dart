import 'dart:async';
import 'dart:convert';
import 'dart:typed_data';

import '../common.dart';

/// Callback invoked when an async publish fails (e.g. timeout, no responders).
typedef MsgErrHandler = void Function(Msg msg, Object error);

/// Tracing callbacks for JetStream API requests.
class ClientTrace {
  final void Function(String subject, Uint8List data)? requestSent;
  final void Function(String subject, Uint8List data)? responseReceived;

  const ClientTrace({this.requestSent, this.responseReceived});
}

/// Wrapper around a publish ack future with convenience accessors.
class PubAckFuture {
  final Future<PubAck> future;
  final String? msgId;

  PubAckFuture(this.future, {this.msgId});
}

class PubOpts {
  final String? msgId;
  final String? expectStream;
  final int? expectLastSequence;
  final int? expectLastSequencePerSubject;
  final String? expectLastMsgId;

  const PubOpts({
    this.msgId,
    this.expectStream,
    this.expectLastSequence,
    this.expectLastSequencePerSubject,
    this.expectLastMsgId,
  });

  Map<String, List<String>> get headers {
    final h = <String, List<String>>{};
    if (msgId != null) h['Nats-Msg-Id'] = [msgId!];
    if (expectStream != null) h['Nats-Expected-Stream'] = [expectStream!];
    if (expectLastSequence != null)
      h['Nats-Expected-Last-Sequence'] = [expectLastSequence!.toString()];
    if (expectLastSequencePerSubject != null)
      h['Nats-Expected-Last-Subject-Sequence'] = [
        expectLastSequencePerSubject!.toString()
      ];
    if (expectLastMsgId != null)
      h['Nats-Expected-Last-Msg-Id'] = [expectLastMsgId!];
    return h;
  }
}

class JetStreamApiError implements Exception {
  final String message;
  final int code;
  final int? errCode;

  JetStreamApiError(this.message, this.code, [this.errCode]);

  @override
  String toString() =>
      'JetStreamApiError: $message ($code${errCode != null ? ", $errCode" : ""})';
}

enum RetentionPolicy { limits, interest, workQueue }

enum DiscardPolicy { old, newPolicy } // 'new' is a reserved keyword

enum StorageType { file, memory }

enum StoreCompression { none, s2 }

class Placement {
  String cluster;
  List<String>? tags;

  Placement({required this.cluster, this.tags});

  factory Placement.fromJson(Map<String, dynamic> json) {
    return Placement(
      cluster: json['cluster'],
      tags: json['tags'] != null ? List<String>.from(json['tags']) : null,
    );
  }

  Map<String, dynamic> toJson() {
    return {
      'cluster': cluster,
      if (tags != null) 'tags': tags,
    };
  }
}

class ExternalStream {
  String api;
  String? deliver;

  ExternalStream({required this.api, this.deliver});

  factory ExternalStream.fromJson(Map<String, dynamic> json) {
    return ExternalStream(
      api: json['api'],
      deliver: json['deliver'],
    );
  }

  Map<String, dynamic> toJson() {
    return {
      'api': api,
      if (deliver != null) 'deliver': deliver,
    };
  }
}

class SubjectTransform {
  String src;
  String dest;

  SubjectTransform({required this.src, required this.dest});

  factory SubjectTransform.fromJson(Map<String, dynamic> json) {
    return SubjectTransform(
      src: json['src'],
      dest: json['dest'],
    );
  }

  Map<String, dynamic> toJson() {
    return {
      'src': src,
      'dest': dest,
    };
  }
}

class RePublish {
  String src;
  String dest;
  bool headersOnly;

  RePublish({required this.src, required this.dest, this.headersOnly = false});

  factory RePublish.fromJson(Map<String, dynamic> json) {
    return RePublish(
      src: json['src'],
      dest: json['dest'],
      headersOnly: json['headers_only'] ?? false,
    );
  }

  Map<String, dynamic> toJson() {
    return {
      'src': src,
      'dest': dest,
      'headers_only': headersOnly,
    };
  }
}

class StreamConsumerLimits {
  Duration? inactiveThreshold;
  int? maxAckPending;

  StreamConsumerLimits({this.inactiveThreshold, this.maxAckPending});

  factory StreamConsumerLimits.fromJson(Map<String, dynamic> json) {
    return StreamConsumerLimits(
      inactiveThreshold: json['inactive_threshold'] != null
          ? Duration(microseconds: json['inactive_threshold'] ~/ 1000)
          : null,
      maxAckPending: json['max_ack_pending'],
    );
  }

  Map<String, dynamic> toJson() {
    return {
      if (inactiveThreshold != null)
        'inactive_threshold': inactiveThreshold!.inMicroseconds * 1000,
      if (maxAckPending != null) 'max_ack_pending': maxAckPending,
    };
  }
}

class StreamSource {
  String name;
  int? optStartSeq;
  DateTime? optStartTime;
  String? filterSubject;
  List<SubjectTransform>? subjectTransforms;
  ExternalStream? external;

  StreamSource({
    required this.name,
    this.optStartSeq,
    this.optStartTime,
    this.filterSubject,
    this.subjectTransforms,
    this.external,
  });

  factory StreamSource.fromJson(Map<String, dynamic> json) {
    return StreamSource(
      name: json['name'],
      optStartSeq: json['opt_start_seq'],
      optStartTime: json['opt_start_time'] != null
          ? DateTime.parse(json['opt_start_time'])
          : null,
      filterSubject: json['filter_subject'],
      subjectTransforms: json['subject_transforms'] != null
          ? (json['subject_transforms'] as List)
              .map((e) => SubjectTransform.fromJson(e))
              .toList()
          : null,
      external: json['external'] != null
          ? ExternalStream.fromJson(json['external'])
          : null,
    );
  }

  Map<String, dynamic> toJson() {
    return {
      'name': name,
      if (optStartSeq != null) 'opt_start_seq': optStartSeq,
      if (optStartTime != null)
        'opt_start_time': optStartTime!.toIso8601String(),
      if (filterSubject != null) 'filter_subject': filterSubject,
      if (subjectTransforms != null)
        'subject_transforms':
            subjectTransforms!.map((e) => e.toJson()).toList(),
      if (external != null) 'external': external!.toJson(),
    };
  }
}

class StreamConfig {
  String name;
  String? description;
  List<String>? subjects;
  RetentionPolicy retention;
  int maxConsumers;
  int maxMsgs;
  int maxBytes;
  DiscardPolicy discard;
  Duration maxAge;
  int maxMsgsPerSubject;
  int maxMsgSize;
  StorageType storage;
  int replicas;
  bool noAck;
  Duration duplicateWindow;
  Placement? placement;
  StreamSource? mirror;
  List<StreamSource>? sources;
  bool sealed;
  bool denyDelete;
  bool denyPurge;
  bool allowRollup;
  StoreCompression compression;
  int firstSeq;
  SubjectTransform? subjectTransform;
  RePublish? rePublish;
  bool allowDirect;
  bool mirrorDirect;
  StreamConsumerLimits? consumerLimits;
  Map<String, String>? metadata;
  bool allowMsgTTL;
  Duration? subjectDeleteMarkerTTL;
  bool discardNewPerSubject;
  bool allowMsgCounter;
  bool allowAtomicPublish;
  bool allowMsgSchedules;

  StreamConfig({
    required this.name,
    this.description,
    this.subjects,
    this.retention = RetentionPolicy.limits,
    this.maxConsumers = -1,
    this.maxMsgs = -1,
    this.maxBytes = -1,
    this.discard = DiscardPolicy.old,
    this.maxAge = Duration.zero,
    this.maxMsgsPerSubject = -1,
    this.maxMsgSize = -1,
    this.storage = StorageType.file,
    this.replicas = 1,
    this.noAck = false,
    this.duplicateWindow = const Duration(minutes: 2),
    this.placement,
    this.mirror,
    this.sources,
    this.sealed = false,
    this.denyDelete = false,
    this.denyPurge = false,
    this.allowRollup = false,
    this.compression = StoreCompression.none,
    this.firstSeq = 0,
    this.subjectTransform,
    this.rePublish,
    this.allowDirect = false,
    this.mirrorDirect = false,
    this.consumerLimits,
    this.metadata,
    this.allowMsgTTL = false,
    this.subjectDeleteMarkerTTL,
    this.discardNewPerSubject = false,
    this.allowMsgCounter = false,
    this.allowAtomicPublish = false,
    this.allowMsgSchedules = false,
  });

  factory StreamConfig.fromJson(Map<String, dynamic> json) {
    return StreamConfig(
      name: json['name'],
      description: json['description'],
      subjects:
          json['subjects'] != null ? List<String>.from(json['subjects']) : null,
      retention: _parseRetention(json['retention']),
      maxConsumers: json['max_consumers'] ?? -1,
      maxMsgs: json['max_msgs'] ?? -1,
      maxBytes: json['max_bytes'] ?? -1,
      discard: _parseDiscard(json['discard']),
      maxAge: Duration(microseconds: (json['max_age'] ?? 0) ~/ 1000),
      maxMsgsPerSubject: json['max_msgs_per_subject'] ?? -1,
      maxMsgSize: json['max_msg_size'] ?? -1,
      storage: _parseStorage(json['storage']),
      replicas: json['num_replicas'] ?? 1,
      noAck: json['no_ack'] ?? false,
      duplicateWindow:
          Duration(microseconds: (json['duplicate_window'] ?? 0) ~/ 1000),
      placement: json['placement'] != null
          ? Placement.fromJson(json['placement'])
          : null,
      mirror:
          json['mirror'] != null ? StreamSource.fromJson(json['mirror']) : null,
      sources: json['sources'] != null
          ? (json['sources'] as List)
              .map((e) => StreamSource.fromJson(e))
              .toList()
          : null,
      sealed: json['sealed'] ?? false,
      denyDelete: json['deny_delete'] ?? false,
      denyPurge: json['deny_purge'] ?? false,
      allowRollup: json['allow_rollup_hdrs'] ?? false,
      compression: _parseCompression(json['compression']),
      firstSeq: json['first_seq'] ?? 0,
      subjectTransform: json['subject_transform'] != null
          ? SubjectTransform.fromJson(json['subject_transform'])
          : null,
      rePublish: json['republish'] != null
          ? RePublish.fromJson(json['republish'])
          : null,
      allowDirect: json['allow_direct'] ?? false,
      mirrorDirect: json['mirror_direct'] ?? false,
      consumerLimits: json['consumer_limits'] != null
          ? StreamConsumerLimits.fromJson(json['consumer_limits'])
          : null,
      metadata: json['metadata'] != null
          ? Map<String, String>.from(json['metadata'])
          : null,
      allowMsgTTL: json['allow_msg_ttl'] ?? false,
      subjectDeleteMarkerTTL: json['subject_delete_marker_ttl'] != null
          ? Duration(microseconds: json['subject_delete_marker_ttl'] ~/ 1000)
          : null,
      discardNewPerSubject: json['discard_new_per_subject'] ?? false,
      allowMsgCounter: json['allow_msg_counter'] ?? false,
      allowAtomicPublish: json['allow_atomic'] ?? false,
      allowMsgSchedules: json['allow_msg_schedules'] ?? false,
    );
  }

  static RetentionPolicy _parseRetention(String? val) {
    if (val == 'interest') return RetentionPolicy.interest;
    if (val == 'workqueue') return RetentionPolicy.workQueue;
    return RetentionPolicy.limits;
  }

  static DiscardPolicy _parseDiscard(String? val) {
    if (val == 'new') return DiscardPolicy.newPolicy;
    return DiscardPolicy.old;
  }

  static StorageType _parseStorage(String? val) {
    if (val == 'memory') return StorageType.memory;
    return StorageType.file;
  }

  static StoreCompression _parseCompression(String? val) {
    if (val == 's2') return StoreCompression.s2;
    return StoreCompression.none;
  }

  Map<String, dynamic> toJson() {
    return {
      'name': name,
      if (description != null) 'description': description,
      if (subjects != null) 'subjects': subjects,
      'retention': retention == RetentionPolicy.limits
          ? 'limits'
          : (retention == RetentionPolicy.interest ? 'interest' : 'workqueue'),
      'max_consumers': maxConsumers,
      'max_msgs': maxMsgs,
      'max_bytes': maxBytes,
      'discard': discard == DiscardPolicy.old ? 'old' : 'new',
      'max_age': maxAge.inMicroseconds * 1000, // nanoseconds
      'max_msgs_per_subject': maxMsgsPerSubject,
      if (maxMsgSize > 0) 'max_msg_size': maxMsgSize,
      'storage': storage == StorageType.file ? 'file' : 'memory',
      'num_replicas': replicas,
      if (noAck) 'no_ack': noAck,
      'duplicate_window': duplicateWindow.inMicroseconds * 1000,
      if (placement != null) 'placement': placement!.toJson(),
      if (mirror != null) 'mirror': mirror!.toJson(),
      if (sources != null) 'sources': sources!.map((e) => e.toJson()).toList(),
      if (sealed) 'sealed': sealed,
      if (denyDelete) 'deny_delete': denyDelete,
      if (denyPurge) 'deny_purge': denyPurge,
      if (allowRollup) 'allow_rollup_hdrs': allowRollup,
      'compression': compression == StoreCompression.none ? 'none' : 's2',
      if (firstSeq > 0) 'first_seq': firstSeq,
      if (subjectTransform != null)
        'subject_transform': subjectTransform!.toJson(),
      if (rePublish != null) 'republish': rePublish!.toJson(),
      'allow_direct': allowDirect,
      'mirror_direct': mirrorDirect,
      if (consumerLimits != null) 'consumer_limits': consumerLimits!.toJson(),
      if (metadata != null) 'metadata': metadata,
      if (allowMsgTTL) 'allow_msg_ttl': allowMsgTTL,
      if (subjectDeleteMarkerTTL != null)
        'subject_delete_marker_ttl':
            subjectDeleteMarkerTTL!.inMicroseconds * 1000,
      if (discardNewPerSubject) 'discard_new_per_subject': discardNewPerSubject,
      if (allowMsgCounter) 'allow_msg_counter': allowMsgCounter,
      if (allowAtomicPublish) 'allow_atomic': allowAtomicPublish,
      if (allowMsgSchedules) 'allow_msg_schedules': allowMsgSchedules,
    };
  }
}

class StreamInfo {
  StreamConfig config;
  DateTime created;
  StreamState state;
  ClusterInfo? cluster;
  StreamSourceInfo? mirror;
  List<StreamSourceInfo>? sources;

  StreamInfo({
    required this.config,
    required this.created,
    required this.state,
    this.cluster,
    this.mirror,
    this.sources,
  });

  factory StreamInfo.fromJson(Map<String, dynamic> json) {
    return StreamInfo(
      config: StreamConfig.fromJson(json['config']),
      created: DateTime.parse(json['created']),
      state: StreamState.fromJson(json['state']),
      cluster: json['cluster'] != null
          ? ClusterInfo.fromJson(Map<String, dynamic>.from(json['cluster']))
          : null,
      mirror: json['mirror'] != null
          ? StreamSourceInfo.fromJson(Map<String, dynamic>.from(json['mirror']))
          : null,
      sources: json['sources'] != null
          ? (json['sources'] as List)
              .map((e) =>
                  StreamSourceInfo.fromJson(Map<String, dynamic>.from(e)))
              .toList()
          : null,
    );
  }
}

class StreamState {
  int messages;
  int bytes;
  int firstSeq;
  DateTime firstTime;
  int lastSeq;
  DateTime lastTime;
  int consumerCount;
  int numDeleted;
  int numSubjects;
  List<int>? deleted;
  Map<String, int>? subjects;

  StreamState({
    required this.messages,
    required this.bytes,
    required this.firstSeq,
    required this.firstTime,
    required this.lastSeq,
    required this.lastTime,
    required this.consumerCount,
    this.numDeleted = 0,
    this.numSubjects = 0,
    this.deleted,
    this.subjects,
  });

  factory StreamState.fromJson(Map<String, dynamic> json) {
    return StreamState(
      messages: json['messages'],
      bytes: json['bytes'],
      firstSeq: json['first_seq'],
      firstTime: DateTime.parse(json['first_ts']),
      lastSeq: json['last_seq'],
      lastTime: DateTime.parse(json['last_ts']),
      consumerCount: json['consumer_count'],
      numDeleted: json['num_deleted'] ?? 0,
      numSubjects: json['num_subjects'] ?? 0,
      deleted: json['deleted'] != null ? List<int>.from(json['deleted']) : null,
      subjects: json['subjects'] != null
          ? Map<String, int>.from(json['subjects'])
          : null,
    );
  }
}

class PubAck {
  final String stream;
  final int seq;
  final bool duplicate;
  final String? domain;
  final String? value;

  PubAck({
    required this.stream,
    required this.seq,
    this.duplicate = false,
    this.domain,
    this.value,
  });

  factory PubAck.fromJson(Map<String, dynamic> json) {
    return PubAck(
      stream: json['stream'],
      seq: json['seq'],
      duplicate: json['duplicate'] ?? false,
      domain: json['domain'],
      value: json['val'],
    );
  }

  @override
  String toString() => 'PubAck(stream: $stream, seq: $seq, dup: $duplicate)';
}

class StoredMsg {
  String subject;
  int sequence;
  Uint8List data;
  DateTime time;
  Map<String, List<String>>? header;

  StoredMsg({
    required this.subject,
    required this.sequence,
    required this.data,
    required this.time,
    this.header,
  });

  factory StoredMsg.fromJson(Map<String, dynamic> json) {
    var msg = json['message'];
    if (msg == null) throw Exception('Invalid StoredMsg JSON');

    Uint8List data = Uint8List(0);
    if (msg['data'] != null) {
      data = base64Decode(msg['data']);
    }

    Map<String, List<String>>? header;
    if (msg['hdrs'] != null) {
      var hdrsBytes = base64Decode(msg['hdrs']);
      // We need a helper to parse headers from bytes.
      // Since we don't have easy access to Client's private _parseHeaders,
      // we might need to duplicate logic or expose it.
      // For now, let's just implement a simple parser here or rely on specific format.
      // The format is standard HTTP-like headers: "NATS/1.0\r\nKey: Val\r\n\r\n"
      header = _parseHeaders(hdrsBytes);
    }

    return StoredMsg(
      subject: msg['subject'],
      sequence: msg['seq'],
      data: data,
      time: DateTime.parse(msg['time']),
      header: header,
    );
  }

  static Map<String, List<String>> _parseHeaders(Uint8List headerBytes) {
    var headers = <String, List<String>>{};
    String s = utf8.decode(headerBytes);
    var lines = s.split('\r\n');

    for (var i = 1; i < lines.length; i++) {
      var line = lines[i].trim();
      if (line.isEmpty) continue;
      var idx = line.indexOf(':');
      if (idx > 0) {
        var key = line.substring(0, idx).trim();
        var val = line.substring(idx + 1).trim();
        if (headers.containsKey(key)) {
          headers[key]!.add(val);
        } else {
          headers[key] = [val];
        }
      }
    }
    return headers;
  }
}

// ... existing code ...

enum DeliverPolicy {
  all,
  last,
  newPolicy,
  byStartSequence,
  byStartTime,
  lastPerSubject
}

enum AckPolicy { none, all, explicit, explicitAll }

enum ReplayPolicy { instant, original }

enum PriorityPolicy { none, pinned, overflow, prioritized }

class PriorityGroupState {
  String group;
  String? pinnedClientId;
  DateTime? pinnedTs;

  PriorityGroupState({
    required this.group,
    this.pinnedClientId,
    this.pinnedTs,
  });

  factory PriorityGroupState.fromJson(Map<String, dynamic> json) {
    return PriorityGroupState(
      group: json['group'],
      pinnedClientId: json['pinned_client_id'],
      pinnedTs:
          json['pinned_ts'] != null ? DateTime.parse(json['pinned_ts']) : null,
    );
  }
}

class ConsumerConfig {
  String? name;
  String? durable;
  String? description;
  String? deliverSubject;
  String? deliverGroup;
  DeliverPolicy deliverPolicy;
  int? optStartSeq;
  DateTime? optStartTime;
  AckPolicy ackPolicy;
  Duration ackWait;
  int maxDeliver;
  String? filterSubject;
  ReplayPolicy replayPolicy;
  int? rateLimit; // bits per second
  int? sampleFreq;
  int? maxWaiting;
  int? maxAckPending;
  bool? flowControl;
  Duration? heartbeat;
  bool? headersOnly;
  int? maxBatch;
  Duration? maxExpires;
  Duration? inactiveThreshold;
  int? replicas;
  bool? memoryStorage;
  Map<String, String>? metadata;
  List<Duration>? backoff;
  int? maxRequestMaxBytes;
  List<String>? filterSubjects;
  DateTime? pauseUntil;
  PriorityPolicy priorityPolicy;
  Duration? pinnedTTL;
  List<String>? priorityGroups;

  ConsumerConfig({
    this.name,
    this.durable,
    this.description,
    this.deliverSubject,
    this.deliverGroup,
    this.deliverPolicy = DeliverPolicy.all,
    this.optStartSeq,
    this.optStartTime,
    this.ackPolicy = AckPolicy.explicit,
    this.ackWait = const Duration(seconds: 30),
    this.maxDeliver = -1,
    this.filterSubject,
    this.replayPolicy = ReplayPolicy.instant,
    this.rateLimit,
    this.sampleFreq,
    this.maxWaiting,
    this.maxAckPending,
    this.flowControl,
    this.heartbeat,
    this.headersOnly,
    this.maxBatch,
    this.maxExpires,
    this.inactiveThreshold,
    this.replicas,
    this.memoryStorage,
    this.metadata,
    this.backoff,
    this.maxRequestMaxBytes,
    this.filterSubjects,
    this.pauseUntil,
    this.priorityPolicy = PriorityPolicy.none,
    this.pinnedTTL,
    this.priorityGroups,
  });

  factory ConsumerConfig.fromJson(Map<String, dynamic> json) {
    return ConsumerConfig(
      name: json['name'],
      durable: json['durable_name'],
      description: json['description'],
      deliverSubject: json['deliver_subject'],
      deliverGroup: json['deliver_group'],
      deliverPolicy: _parseDeliverPolicy(json['deliver_policy']),
      optStartSeq: json['opt_start_seq'],
      optStartTime: json['opt_start_time'] != null
          ? DateTime.parse(json['opt_start_time'])
          : null,
      ackPolicy: _parseAckPolicy(json['ack_policy']),
      ackWait: Duration(
          microseconds:
              (json['ack_wait'] ?? 30000000000) ~/ 1000), // default 30s
      maxDeliver: json['max_deliver'] ?? -1,
      filterSubject: json['filter_subject'],
      replayPolicy: _parseReplayPolicy(json['replay_policy']),
      rateLimit: json['rate_limit_bps'],
      sampleFreq: json['sample_freq'] != null
          ? int.tryParse(json['sample_freq'].toString().replaceAll('%', ''))
          : null,
      maxWaiting: json['max_waiting'],
      maxAckPending: json['max_ack_pending'],
      flowControl: json['flow_control'],
      heartbeat: json['idle_heartbeat'] != null
          ? Duration(microseconds: json['idle_heartbeat'] ~/ 1000)
          : null,
      headersOnly: json['headers_only'],
      maxBatch: json['max_batch'],
      maxExpires: json['max_expires'] != null
          ? Duration(microseconds: json['max_expires'] ~/ 1000)
          : null,
      inactiveThreshold: json['inactive_threshold'] != null
          ? Duration(microseconds: json['inactive_threshold'] ~/ 1000)
          : null,
      replicas: json['num_replicas'],
      memoryStorage: json['mem_storage'],
      metadata: json['metadata'] != null
          ? Map<String, String>.from(json['metadata'])
          : null,
      backoff: json['backoff'] != null
          ? (json['backoff'] as List)
              .map((e) => Duration(microseconds: e ~/ 1000))
              .toList()
          : null,
      maxRequestMaxBytes: json['max_request_max_bytes'],
      filterSubjects: json['filter_subjects'] != null
          ? List<String>.from(json['filter_subjects'])
          : null,
      pauseUntil: json['pause_until'] != null
          ? DateTime.parse(json['pause_until'])
          : null,
      priorityPolicy: _parsePriorityPolicy(json['priority_policy']),
      pinnedTTL: json['priority_timeout'] != null
          ? Duration(microseconds: json['priority_timeout'] ~/ 1000)
          : null,
      priorityGroups: json['priority_groups'] != null
          ? List<String>.from(json['priority_groups'])
          : null,
    );
  }

  static DeliverPolicy _parseDeliverPolicy(String? val) {
    switch (val) {
      case 'last':
        return DeliverPolicy.last;
      case 'new':
        return DeliverPolicy.newPolicy;
      case 'by_start_sequence':
        return DeliverPolicy.byStartSequence;
      case 'by_start_time':
        return DeliverPolicy.byStartTime;
      case 'last_per_subject':
        return DeliverPolicy.lastPerSubject;
      case 'all':
      default:
        return DeliverPolicy.all;
    }
  }

  static AckPolicy _parseAckPolicy(String? val) {
    switch (val) {
      case 'none':
        return AckPolicy.none;
      case 'all':
        return AckPolicy.all;
      case 'explicit':
      default:
        return AckPolicy.explicit;
    }
  }

  static ReplayPolicy _parseReplayPolicy(String? val) {
    if (val == 'original') return ReplayPolicy.original;
    return ReplayPolicy.instant;
  }

  static PriorityPolicy _parsePriorityPolicy(String? val) {
    switch (val) {
      case 'pinned_client':
        return PriorityPolicy.pinned;
      case 'overflow':
        return PriorityPolicy.overflow;
      case 'prioritized':
        return PriorityPolicy.prioritized;
      default:
        return PriorityPolicy.none;
    }
  }

  static String _priorityPolicyString(PriorityPolicy val) {
    switch (val) {
      case PriorityPolicy.pinned:
        return 'pinned_client';
      case PriorityPolicy.overflow:
        return 'overflow';
      case PriorityPolicy.prioritized:
        return 'prioritized';
      default:
        return 'none';
    }
  }

  Map<String, dynamic> toJson() {
    return {
      if (name != null) 'name': name,
      if (durable != null) 'durable_name': durable,
      if (description != null) 'description': description,
      if (deliverSubject != null) 'deliver_subject': deliverSubject,
      if (deliverGroup != null) 'deliver_group': deliverGroup,
      'deliver_policy': deliverPolicy.name == 'newPolicy'
          ? 'new'
          : (deliverPolicy.name == 'byStartSequence'
              ? 'by_start_sequence'
              : (deliverPolicy.name == 'byStartTime'
                  ? 'by_start_time'
                  : (deliverPolicy.name == 'lastPerSubject'
                      ? 'last_per_subject'
                      : deliverPolicy.name))),
      if (optStartSeq != null) 'opt_start_seq': optStartSeq,
      if (optStartTime != null)
        'opt_start_time': optStartTime!.toIso8601String(),
      'ack_policy': ackPolicy.name,
      'ack_wait': ackWait.inMicroseconds * 1000,
      if (maxDeliver != -1) 'max_deliver': maxDeliver,
      if (filterSubject != null) 'filter_subject': filterSubject,
      'replay_policy': replayPolicy.name,
      if (rateLimit != null) 'rate_limit_bps': rateLimit,
      if (sampleFreq != null) 'sample_freq': '$sampleFreq%',
      if (maxWaiting != null) 'max_waiting': maxWaiting,
      if (maxAckPending != null) 'max_ack_pending': maxAckPending,
      if (flowControl != null) 'flow_control': flowControl,
      if (heartbeat != null) 'idle_heartbeat': heartbeat!.inMicroseconds * 1000,
      if (headersOnly != null) 'headers_only': headersOnly,
      if (maxBatch != null) 'max_batch': maxBatch,
      if (maxExpires != null) 'max_expires': maxExpires!.inMicroseconds * 1000,
      if (inactiveThreshold != null)
        'inactive_threshold': inactiveThreshold!.inMicroseconds * 1000,
      if (replicas != null) 'num_replicas': replicas,
      if (memoryStorage != null) 'mem_storage': memoryStorage,
      if (metadata != null) 'metadata': metadata,
      if (backoff != null)
        'backoff': backoff!.map((e) => e.inMicroseconds * 1000).toList(),
      if (maxRequestMaxBytes != null)
        'max_request_max_bytes': maxRequestMaxBytes,
      if (filterSubjects != null) 'filter_subjects': filterSubjects,
      if (pauseUntil != null) 'pause_until': pauseUntil!.toIso8601String(),
      if (priorityPolicy != PriorityPolicy.none)
        'priority_policy': _priorityPolicyString(priorityPolicy),
      if (pinnedTTL != null)
        'priority_timeout': pinnedTTL!.inMicroseconds * 1000,
      if (priorityGroups != null) 'priority_groups': priorityGroups,
    };
  }
}

class SequenceInfo {
  int consumer;
  int stream;
  DateTime? last; // last_active

  SequenceInfo(this.consumer, this.stream, this.last);

  factory SequenceInfo.fromJson(Map<String, dynamic> json) {
    return SequenceInfo(
      json['consumer_seq'],
      json['stream_seq'],
      json['last_active'] != null ? DateTime.parse(json['last_active']) : null,
    );
  }
}

class PeerInfo {
  String name;
  bool current;
  bool offline;
  Duration active;
  int lag;

  PeerInfo({
    required this.name,
    this.current = false,
    this.offline = false,
    this.active = Duration.zero,
    this.lag = 0,
  });

  factory PeerInfo.fromJson(Map<String, dynamic> json) {
    return PeerInfo(
      name: json['name'] ?? '',
      current: json['current'] ?? false,
      offline: json['offline'] ?? false,
      active: json['active'] != null
          ? Duration(microseconds: json['active'] ~/ 1000)
          : Duration.zero,
      lag: json['lag'] ?? 0,
    );
  }
}

class ClusterInfo {
  String? name;
  String? leader;
  String? raftGroup;
  DateTime? leaderSince;
  List<PeerInfo>? replicas;

  ClusterInfo({
    this.name,
    this.leader,
    this.raftGroup,
    this.leaderSince,
    this.replicas,
  });

  factory ClusterInfo.fromJson(Map<String, dynamic> json) {
    return ClusterInfo(
      name: json['name'],
      leader: json['leader'],
      raftGroup: json['raft_group'],
      leaderSince: json['leader_since'] != null
          ? DateTime.parse(json['leader_since'])
          : null,
      replicas: json['replicas'] != null
          ? (json['replicas'] as List)
              .map((e) => PeerInfo.fromJson(Map<String, dynamic>.from(e)))
              .toList()
          : null,
    );
  }
}

class StreamSourceInfo {
  String name;
  int lag;
  Duration active;
  String? filterSubject;
  List<SubjectTransform>? subjectTransforms;

  StreamSourceInfo({
    required this.name,
    this.lag = 0,
    this.active = Duration.zero,
    this.filterSubject,
    this.subjectTransforms,
  });

  factory StreamSourceInfo.fromJson(Map<String, dynamic> json) {
    return StreamSourceInfo(
      name: json['name'] ?? '',
      lag: json['lag'] ?? 0,
      active: json['active'] != null
          ? Duration(microseconds: json['active'] ~/ 1000)
          : Duration.zero,
      filterSubject: json['filter_subject'],
      subjectTransforms: json['subject_transforms'] != null
          ? (json['subject_transforms'] as List)
              .map((e) => SubjectTransform.fromJson(e))
              .toList()
          : null,
    );
  }
}

class ConsumerInfo {
  String stream;
  String name;
  ConsumerConfig config;
  DateTime created;
  DateTime? pushed; // timestamp
  DateTime? acked; // timestamp
  SequenceInfo? delivered;
  SequenceInfo? ackFloor;
  int numAckPending;
  int numRedelivered;
  int numWaiting;
  int numPending;
  ClusterInfo? cluster;
  bool pushBound;
  DateTime ts;
  bool paused;
  Duration? pauseRemaining;
  List<PriorityGroupState>? priorityGroups;

  ConsumerInfo({
    required this.stream,
    required this.name,
    required this.config,
    required this.created,
    this.pushed,
    this.acked,
    this.delivered,
    this.ackFloor,
    this.numAckPending = 0,
    this.numRedelivered = 0,
    this.numWaiting = 0,
    this.numPending = 0,
    this.cluster,
    this.pushBound = false,
    required this.ts,
    this.paused = false,
    this.pauseRemaining,
    this.priorityGroups,
  });

  factory ConsumerInfo.fromJson(Map<String, dynamic> json) {
    return ConsumerInfo(
      stream: json['stream_name'],
      name: json['name'],
      config:
          ConsumerConfig.fromJson(Map<String, dynamic>.from(json['config'])),
      created: DateTime.parse(json['created']),
      pushed: json['push_bound'] == true
          ? DateTime.now()
          : null, // Not a timestamp in JSON usually? "push_bound" is boolean in Go struct? No, it's boolean.
      acked: null, // 'acked' isn't a direct field usually
      delivered: json['delivered'] != null
          ? SequenceInfo.fromJson(Map<String, dynamic>.from(json['delivered']))
          : null,
      ackFloor: json['ack_floor'] != null
          ? SequenceInfo.fromJson(Map<String, dynamic>.from(json['ack_floor']))
          : null,
      numAckPending: json['num_ack_pending'] ?? 0,
      numRedelivered: json['num_redelivered'] ?? 0,
      numWaiting: json['num_waiting'] ?? 0,
      numPending: json['num_pending'] ?? 0,
      cluster: json['cluster'] != null
          ? ClusterInfo.fromJson(Map<String, dynamic>.from(json['cluster']))
          : null,
      pushBound: json['push_bound'] == true,
      ts: json['ts'] != null ? DateTime.parse(json['ts']) : DateTime.now(),
      paused: json['paused'] ?? false,
      pauseRemaining: json['pause_remaining'] != null
          ? Duration(microseconds: json['pause_remaining'] ~/ 1000)
          : null,
      priorityGroups: json['priority_groups'] != null
          ? (json['priority_groups'] as List)
              .map((e) =>
                  PriorityGroupState.fromJson(Map<String, dynamic>.from(e)))
              .toList()
          : null,
    );
  }
}

class ConsumerPauseResponse {
  final bool paused;
  final DateTime? pauseUntil;
  final Duration? pauseRemaining;

  ConsumerPauseResponse({
    required this.paused,
    this.pauseUntil,
    this.pauseRemaining,
  });

  factory ConsumerPauseResponse.fromJson(Map<String, dynamic> json) {
    return ConsumerPauseResponse(
      paused: json['paused'] ?? false,
      pauseUntil: json['pause_until'] != null
          ? DateTime.parse(json['pause_until'])
          : null,
      pauseRemaining: json['pause_remaining'] != null
          ? Duration(microseconds: (json['pause_remaining'] as num) ~/ 1000)
          : null,
    );
  }
}

class AccountLimits {
  final int maxMemory;
  final int maxStorage;
  final int maxStreams;
  final int maxConsumers;
  final int maxAckPending;
  final int memoryMaxStreamBytes;
  final int storeMaxStreamBytes;
  final bool maxBytesRequired;

  AccountLimits({
    this.maxMemory = 0,
    this.maxStorage = 0,
    this.maxStreams = 0,
    this.maxConsumers = 0,
    this.maxAckPending = 0,
    this.memoryMaxStreamBytes = 0,
    this.storeMaxStreamBytes = 0,
    this.maxBytesRequired = false,
  });

  factory AccountLimits.fromJson(Map<String, dynamic> json) {
    return AccountLimits(
      maxMemory: json['max_memory'] ?? 0,
      maxStorage: json['max_storage'] ?? 0,
      maxStreams: json['max_streams'] ?? 0,
      maxConsumers: json['max_consumers'] ?? 0,
      maxAckPending: json['max_ack_pending'] ?? 0,
      memoryMaxStreamBytes: json['memory_max_stream_bytes'] ?? 0,
      storeMaxStreamBytes: json['store_max_stream_bytes'] ?? 0,
      maxBytesRequired: json['max_bytes_required'] ?? false,
    );
  }
}

class AccountApiStats {
  final int total;
  final int errors;
  final int level;
  final int inflight;

  AccountApiStats({
    this.total = 0,
    this.errors = 0,
    this.level = 0,
    this.inflight = 0,
  });

  factory AccountApiStats.fromJson(Map<String, dynamic> json) {
    return AccountApiStats(
      total: json['total'] ?? 0,
      errors: json['errors'] ?? 0,
      level: json['level'] ?? 0,
      inflight: json['inflight'] ?? 0,
    );
  }
}

class Tier {
  final int memory;
  final int storage;
  final int reservedMemory;
  final int reservedStore;
  final int streams;
  final int consumers;
  final AccountLimits limits;

  Tier({
    this.memory = 0,
    this.storage = 0,
    this.reservedMemory = 0,
    this.reservedStore = 0,
    this.streams = 0,
    this.consumers = 0,
    required this.limits,
  });

  factory Tier.fromJson(Map<String, dynamic> json) {
    return Tier(
      memory: json['memory'] ?? 0,
      storage: json['storage'] ?? 0,
      reservedMemory: json['reserved_memory'] ?? 0,
      reservedStore: json['reserved_storage'] ?? 0,
      streams: json['streams'] ?? 0,
      consumers: json['consumers'] ?? 0,
      limits: AccountLimits.fromJson(json['limits'] ?? {}),
    );
  }
}

class AccountInfo {
  final int memory;
  final int storage;
  final int streams;
  final int consumers;
  final String? domain;
  final AccountApiStats api;
  final AccountLimits limits;
  final int reservedMemory;
  final int reservedStore;
  final Map<String, Tier>? tiers;

  AccountInfo({
    this.memory = 0,
    this.storage = 0,
    this.streams = 0,
    this.consumers = 0,
    this.domain,
    required this.api,
    required this.limits,
    this.reservedMemory = 0,
    this.reservedStore = 0,
    this.tiers,
  });

  factory AccountInfo.fromJson(Map<String, dynamic> json) {
    return AccountInfo(
      memory: json['memory'] ?? 0,
      storage: json['storage'] ?? 0,
      streams: json['streams'] ?? 0,
      consumers: json['consumers'] ?? 0,
      domain: json['domain'],
      api: AccountApiStats.fromJson(json['api'] ?? {}),
      limits: AccountLimits.fromJson(json['limits'] ?? {}),
      reservedMemory: json['reserved_memory'] ?? 0,
      reservedStore: json['reserved_storage'] ?? 0,
      tiers: json['tiers'] != null
          ? (json['tiers'] as Map<String, dynamic>).map(
              (k, v) => MapEntry(k, Tier.fromJson(Map<String, dynamic>.from(v))))
          : null,
    );
  }
}

class OrderedConsumerConfig {
  String? namePrefix;
  String? filterSubject;
  List<String>? filterSubjects;
  DeliverPolicy deliverPolicy;
  int? optStartSeq;
  DateTime? optStartTime;
  ReplayPolicy replayPolicy;
  Duration? inactiveThreshold;
  bool headersOnly;
  int maxResetAttempts;

  OrderedConsumerConfig({
    this.namePrefix,
    this.filterSubject,
    this.filterSubjects,
    this.deliverPolicy = DeliverPolicy.all,
    this.optStartSeq,
    this.optStartTime,
    this.replayPolicy = ReplayPolicy.instant,
    this.inactiveThreshold,
    this.headersOnly = false,
    this.maxResetAttempts = -1,
  });
}
