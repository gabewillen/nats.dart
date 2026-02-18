import 'dart:async';
import 'dart:convert';
import 'dart:typed_data';

import 'jetstream.dart';
import 'types.dart';

enum KeyValueOp { put, delete, purge }

class KeyValueEntry {
  final String bucket;
  final String key;
  final Uint8List value;
  final int revision;
  final DateTime created;
  final int delta;
  final KeyValueOp operation;

  KeyValueEntry({
    required this.bucket,
    required this.key,
    required this.value,
    required this.revision,
    required this.created,
    required this.delta,
    required this.operation,
  });

  String get stringValue => utf8.decode(value);
}

class KeyValueConfig {
  final String bucket;
  final String? description;
  final int? maxValueSize;
  final int history;
  final Duration ttl;
  final int? maxBytes;
  final StorageType storage;
  final int replicas;
  final Map<String, String>? metadata;
  final bool compression;
  final Placement? placement;
  final StreamSource? mirror;
  final List<StreamSource>? sources;

  KeyValueConfig({
    required this.bucket,
    this.description,
    this.maxValueSize,
    this.history = 1,
    this.ttl = Duration.zero,
    this.maxBytes,
    this.storage = StorageType.file,
    this.replicas = 1,
    this.metadata,
    this.compression = false,
    this.placement,
    this.mirror,
    this.sources,
  });
}

class KeyValueStatus {
  final StreamInfo streamInfo;
  final String bucket;

  KeyValueStatus(this.streamInfo, this.bucket);

  int get values => streamInfo.state.messages;
  int get bytes => streamInfo.state.bytes;
  int get history => streamInfo.config.maxMsgsPerSubject;
  Duration get ttl => streamInfo.config.maxAge;
  String get backingStore => 'JetStream';
}

abstract class KeyWatcher {
  Stream<KeyValueEntry?> get stream;
  Future<void> stop();
}

class _KeyWatcherImpl implements KeyWatcher {
  final ConsumeContext _ctx;
  final Stream<KeyValueEntry?> _stream;

  _KeyWatcherImpl(this._ctx, this._stream);

  @override
  Stream<KeyValueEntry?> get stream => _stream;

  @override
  Future<void> stop() async {
    _ctx.stop();
  }
}

class KeyValue {
  final JetStream _js;
  final String _bucket;
  final String _stream;
  final String _pre;

  KeyValue(this._js, this._bucket, this._stream, this._pre);

  static Future<KeyValue> createBucket(
      JetStream js, KeyValueConfig config) async {
    if (!_isValidBucketName(config.bucket)) {
      throw NatsError("Invalid bucket name");
    }
    var streamName = 'KV_${config.bucket}';
    var subjects = ['\$KV.${config.bucket}.>'];

    // Handle Mirror
    if (config.mirror != null) {
      if (!config.mirror!.name.startsWith('KV_')) {
        config.mirror!.name = 'KV_${config.mirror!.name}';
      }
      subjects = []; // Mirror implies subjects from mirror
    } else if (config.sources != null) {
      for (var source in config.sources!) {
        if (!source.name.startsWith('KV_')) {
          source.name = 'KV_${source.name}';
        }
      }
    }

    var sc = StreamConfig(
      name: streamName,
      description: config.description,
      subjects: subjects.isNotEmpty ? subjects : null,
      maxMsgsPerSubject: config.history,
      maxBytes: config.maxBytes ?? -1,
      maxAge: config.ttl,
      maxMsgSize: config.maxValueSize ?? -1,
      storage: config.storage,
      replicas: config.replicas,
      placement: config.placement,
      mirror: config.mirror,
      sources: config.sources,
      allowRollup: true,
      denyDelete: true,
      allowDirect: true,
      discard: DiscardPolicy.newPolicy,
      compression:
          config.compression ? StoreCompression.s2 : StoreCompression.none,
      metadata: config.metadata,
    );

    await js.addStream(sc);
    return KeyValue(js, config.bucket, streamName, '\$KV.${config.bucket}.');
  }

  static Future<KeyValue> updateBucket(
      JetStream js, KeyValueConfig config) async {
    if (!_isValidBucketName(config.bucket)) {
      throw NatsError("Invalid bucket name");
    }
    var streamName = 'KV_${config.bucket}';
    var subjects = ['\$KV.${config.bucket}.>'];

    // Handle Mirror & Sources logic similar to create
    if (config.mirror != null) {
      if (!config.mirror!.name.startsWith('KV_')) {
        config.mirror!.name = 'KV_${config.mirror!.name}';
      }
      subjects = [];
    } else if (config.sources != null) {
      for (var source in config.sources!) {
        if (!source.name.startsWith('KV_')) {
          source.name = 'KV_${source.name}';
        }
      }
    }

    var sc = StreamConfig(
      name: streamName,
      description: config.description,
      subjects: subjects.isNotEmpty ? subjects : null,
      maxMsgsPerSubject: config.history,
      maxBytes: config.maxBytes ?? -1,
      maxAge: config.ttl,
      maxMsgSize: config.maxValueSize ?? -1,
      storage: config.storage,
      replicas: config.replicas,
      placement: config.placement,
      mirror: config.mirror,
      sources: config.sources,
      allowRollup: true,
      denyDelete: true,
      allowDirect: true,
      discard: DiscardPolicy.newPolicy,
      compression:
          config.compression ? StoreCompression.s2 : StoreCompression.none,
      metadata: config.metadata,
    );

    await js.updateStream(sc);
    return KeyValue(js, config.bucket, streamName, '\$KV.${config.bucket}.');
  }

  static Future<KeyValue> createOrUpdateBucket(
      JetStream js, KeyValueConfig config) async {
    try {
      return await createBucket(js, config);
    } catch (e) {
      return await updateBucket(js, config);
    }
  }

  static Future<KeyValue> bind(JetStream js, String bucket) async {
    if (!_isValidBucketName(bucket)) {
      throw NatsError("Invalid bucket name");
    }
    var streamName = 'KV_$bucket';
    try {
      await js.streamInfo(streamName);
      return KeyValue(js, bucket, streamName, '\$KV.$bucket.');
    } catch (e) {
      if (e is JetStreamApiError && e.code == 404) {
        throw NatsError("Bucket not found");
      }
      if (e.toString().contains("Stream not found")) {
        // Adjust error check
        throw NatsError("Bucket not found");
      }
      rethrow;
    }
  }

  String get bucket => _bucket;

  Future<KeyValueEntry> get(String key) async {
    return _get(key, 0); // 0 means latest
  }

  Future<KeyValueEntry> getRevision(String key, int revision) async {
    return _get(key, revision);
  }

  Future<KeyValueEntry> _get(String key, int revision) async {
    if (!_isValidKey(key)) throw NatsError("Invalid key");

    var subject = '$_pre$key';
    StoredMsg sm;
    try {
      if (revision == 0) {
        sm = await _js.getLastMsg(_stream, subject);
      } else {
        sm = await _js.getMsg(_stream, revision);
        if (sm.subject != subject) {
          throw NatsError("Key not found"); // Sequence mismatch subject
        }
      }
    } catch (e) {
      if (e is JetStreamApiError && e.code == 404) {
        throw NatsError("Key not found");
      }
      if (e.toString().contains("No message found") ||
          e.toString().contains("404")) {
        throw NatsError("Key not found");
      }
      rethrow;
    }

    var op = KeyValueOp.put;
    if (sm.header != null) {
      if (sm.header!.containsKey('KV-Operation')) {
        var opStr = sm.header!['KV-Operation']!.first;
        if (opStr == 'DEL')
          op = KeyValueOp.delete;
        else if (opStr == 'PURGE') op = KeyValueOp.purge;
      }
    }

    if (op == KeyValueOp.delete || op == KeyValueOp.purge) {
      throw NatsError("Key not found"); // Deleted
    }

    return KeyValueEntry(
      bucket: _bucket,
      key: key,
      value: sm.data,
      revision: sm.sequence,
      created: sm.time,
      delta: 0,
      operation: op,
    );
  }

  Future<int> put(String key, Uint8List value) async {
    if (!_isValidKey(key)) throw NatsError("Invalid key");
    var subject = '$_pre$key';
    var pa = await _js.publish(subject, value);
    return pa.seq;
  }

  Future<int> putString(String key, String value) {
    return put(key, Uint8List.fromList(utf8.encode(value)));
  }

  Future<int> create(String key, Uint8List value) async {
    try {
      await get(key);
      throw NatsError("Key exists");
    } catch (e) {
      if (e is! NatsError || e.message != "Key not found") rethrow;
    }
    return update(key, value, 0);
  }

  Future<int> update(String key, Uint8List value, int revision) async {
    if (!_isValidKey(key)) throw NatsError("Invalid key");
    var subject = '$_pre$key';

    var headers = <String, List<String>>{
      'Nats-Expected-Last-Subject-Sequence': ['$revision']
    };

    var pa = await _js.publish(subject, value, headers: headers);
    return pa.seq;
  }

  Future<void> delete(String key, {bool purge = false, int? revision}) async {
    if (!_isValidKey(key)) throw NatsError("Invalid key");
    var subject = '$_pre$key';

    var headers = <String, List<String>>{
      'KV-Operation': [purge ? 'PURGE' : 'DEL']
    };
    if (purge) {
      headers['Nats-Rollup'] = ['sub'];
    }
    if (revision != null) {
      headers['Nats-Expected-Last-Subject-Sequence'] = ['$revision'];
    }

    await _js.publish(subject, Uint8List(0), headers: headers);
  }

  Future<void> purge(String key) => delete(key, purge: true);

  // Watch a single key or wildcard pattern
  Future<KeyWatcher> watch(
    String key, {
    bool includeHistory = false,
    bool ignoreDeletes = false,
    bool metaOnly = false,
    int? resumeFromRevision,
  }) {
    return _watch(
      ['$_pre$key'],
      includeHistory: includeHistory,
      ignoreDeletes: ignoreDeletes,
      metaOnly: metaOnly,
      resumeFromRevision: resumeFromRevision,
    );
  }

  // Watch all keys
  Future<KeyWatcher> watchAll({
    bool includeHistory = false,
    bool ignoreDeletes = false,
    bool metaOnly = false,
    int? resumeFromRevision,
  }) {
    return watch('>',
        includeHistory: includeHistory,
        ignoreDeletes: ignoreDeletes,
        metaOnly: metaOnly,
        resumeFromRevision: resumeFromRevision);
  }

  // Watch a filtered set of keys
  Future<KeyWatcher> watchFiltered(
    List<String> keys, {
    bool includeHistory = false,
    bool ignoreDeletes = false,
    bool metaOnly = false,
    int? resumeFromRevision,
  }) {
    return _watch(
      keys.map((k) => '$_pre$k').toList(),
      includeHistory: includeHistory,
      ignoreDeletes: ignoreDeletes,
      metaOnly: metaOnly,
      resumeFromRevision: resumeFromRevision,
    );
  }

  Future<KeyWatcher> _watch(
    List<String> filterSubjects, {
    bool includeHistory = false,
    bool ignoreDeletes = false,
    bool metaOnly = false,
    int? resumeFromRevision,
  }) async {
    DeliverPolicy deliverPolicy;
    int? optStartSeq;
    if (resumeFromRevision != null) {
      deliverPolicy = DeliverPolicy.byStartSequence;
      optStartSeq = resumeFromRevision;
    } else {
      deliverPolicy =
          includeHistory ? DeliverPolicy.all : DeliverPolicy.lastPerSubject;
    }

    ConsumerConfig config;
    if (filterSubjects.length == 1) {
      config = ConsumerConfig(
        deliverPolicy: deliverPolicy,
        optStartSeq: optStartSeq,
        ackPolicy: AckPolicy.none,
        filterSubject: filterSubjects.first,
        headersOnly: metaOnly,
      );
    } else {
      config = ConsumerConfig(
        deliverPolicy: deliverPolicy,
        optStartSeq: optStartSeq,
        ackPolicy: AckPolicy.none,
        filterSubjects: filterSubjects,
        headersOnly: metaOnly,
      );
    }

    var orderedConsumer = OrderedConsumer(_js.client, _stream, config);
    var controller = StreamController<KeyValueEntry?>();

    bool initDone = false;

    var ctx = orderedConsumer.consume((msg) {
      var op = KeyValueOp.put;
      if (msg.headers != null && msg.headers!.containsKey('KV-Operation')) {
        var opStr = msg.headers!['KV-Operation']!.first;
        if (opStr == 'DEL')
          op = KeyValueOp.delete;
        else if (opStr == 'PURGE') op = KeyValueOp.purge;
      }

      if (ignoreDeletes &&
          (op == KeyValueOp.delete || op == KeyValueOp.purge)) {
        if (!initDone && msg.metadata.pending == 0) {
          initDone = true;
          controller.add(null);
        }
        return;
      }

      var entryKey = msg.subject;
      if (msg.subject.startsWith(_pre)) {
        entryKey = msg.subject.substring(_pre.length);
      }

      var entry = KeyValueEntry(
        bucket: _bucket,
        key: entryKey,
        value: msg.data,
        revision: msg.metadata.streamSeq,
        created:
            DateTime.fromMicrosecondsSinceEpoch(msg.metadata.timestamp ~/ 1000),
        delta: msg.metadata.pending,
        operation: op,
      );
      controller.add(entry);

      if (!initDone && msg.metadata.pending == 0) {
        initDone = true;
        controller.add(null);
      }
    });

    return _KeyWatcherImpl(ctx, controller.stream);
  }

  Future<List<String>> keys({String pattern = '>'}) async {
    var watcher = await watch(pattern, ignoreDeletes: true, metaOnly: true);
    var keys = <String>[];
    var completer = Completer<List<String>>();

    watcher.stream.listen((entry) {
      if (entry == null) {
        if (!completer.isCompleted) completer.complete(keys);
        watcher.stop();
      } else {
        keys.add(entry.key);
      }
    }, onError: (e) {
      if (!completer.isCompleted) completer.completeError(e);
    });

    return completer.future;
  }

  Stream<String> listKeys({String pattern = '>'}) async* {
    var watcher = await watch(pattern, ignoreDeletes: true, metaOnly: true);
    await for (var entry in watcher.stream) {
      if (entry == null) {
        await watcher.stop();
        break;
      }
      yield entry.key;
    }
  }

  Future<List<KeyValueEntry>> history(String key) async {
    var watcher = await watch(key, includeHistory: true);
    var entries = <KeyValueEntry>[];
    var completer = Completer<List<KeyValueEntry>>();

    watcher.stream.listen((entry) {
      if (entry == null) {
        if (!completer.isCompleted) completer.complete(entries);
        watcher.stop();
      } else {
        entries.add(entry);
      }
    }, onError: (e) {
      if (!completer.isCompleted) completer.completeError(e);
    });

    return completer.future;
  }

  Future<KeyValueStatus> status() async {
    var info = await _js.streamInfo(_stream);
    return KeyValueStatus(info, _bucket);
  }

  Future<void> purgeDeletes({Duration? olderThan}) async {
    var watcher = await watch('>', metaOnly: true);
    var deletes = <KeyValueEntry>[];
    var completer = Completer<void>();

    watcher.stream.listen((entry) {
      if (entry == null) {
        completer.complete();
        watcher.stop();
      } else {
        if (entry.operation == KeyValueOp.delete ||
            entry.operation == KeyValueOp.purge) {
          deletes.add(entry);
        }
      }
    }, onError: (e) => completer.completeError(e));

    await completer.future;

    var threshold =
        olderThan != null ? DateTime.now().subtract(olderThan) : null;

    for (var entry in deletes) {
      if (threshold != null && entry.created.isAfter(threshold)) {
        continue;
      }
      await _js.purgeStream(_stream, subject: '$_pre${entry.key}', keep: 1);
    }
  }

  bool _isValidKey(String key) {
    if (key.isEmpty || key.startsWith('.') || key.endsWith('.')) return false;
    return RegExp(r'^[-/_=\.a-zA-Z0-9]+$').hasMatch(key);
  }

  static bool _isValidBucketName(String bucket) {
    if (bucket.isEmpty) return false;
    return RegExp(r'^[a-zA-Z0-9_-]+$').hasMatch(bucket);
  }
}
