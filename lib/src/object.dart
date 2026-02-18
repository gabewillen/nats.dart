import 'dart:async';
import 'dart:convert';
import 'dart:typed_data';

import 'package:convert/convert.dart';
import 'package:crypto/crypto.dart';

import 'jetstream.dart';
import 'nuid.dart';
import 'types.dart';
import 'platform.dart';

class ObjectStoreConfig {
  final String bucket;
  final String? description;
  final Duration? ttl;
  final int? maxBytes;
  final StorageType storage;
  final int replicas;
  final Map<String, String>? metadata;
  final bool compression;
  final Placement? placement;

  ObjectStoreConfig({
    required this.bucket,
    this.description,
    this.ttl,
    this.maxBytes,
    this.storage = StorageType.file,
    this.replicas = 1,
    this.metadata,
    this.compression = false,
    this.placement,
  });
}

class ObjectLink {
  String bucket;
  String name;
  ObjectLink(this.bucket, this.name);

  Map<String, dynamic> toJson() => {'bucket': bucket, 'name': name};
  factory ObjectLink.fromJson(Map<String, dynamic> json) =>
      ObjectLink(json['bucket'], json['name']);
}

class ObjectMetaOptions {
  ObjectLink? link;
  int chunkSize;

  ObjectMetaOptions({this.link, this.chunkSize = 128 * 1024});

  Map<String, dynamic> toJson() => {
        if (link != null) 'link': link!.toJson(),
        'max_chunk_size': chunkSize,
      };

  factory ObjectMetaOptions.fromJson(Map<String, dynamic> json) {
    return ObjectMetaOptions(
      link: json['link'] != null ? ObjectLink.fromJson(json['link']) : null,
      chunkSize: json['max_chunk_size'] ?? 128 * 1024,
    );
  }
}

class ObjectMeta {
  String name;
  String? description;
  Map<String, List<String>>? headers;
  Map<String, String>? metadata;
  ObjectMetaOptions? opts;

  ObjectMeta(this.name,
      {this.description, this.headers, this.metadata, this.opts});

  Map<String, dynamic> toJson() => {
        'name': name,
        if (description != null) 'description': description,
        if (headers != null)
          'headers':
              headers, // Need to serialize? usually headers are in message headers, but here it's meta object JSON.
        // nats.go/object.go: Headers Header `json:"headers,omitempty"`
        // It serializes headers as JSON object?
        // No, Go's Header is map[string][]string. So yes.
        if (metadata != null) 'metadata': metadata,
        if (opts != null) 'options': opts!.toJson(),
      };

  factory ObjectMeta.fromJson(Map<String, dynamic> json) {
    return ObjectMeta(
      json['name'],
      description: json['description'],
      headers: json['headers'] != null
          ? Map<String, List<String>>.from(
              json['headers'].map((k, v) => MapEntry(k, List<String>.from(v))))
          : null,
      metadata: json['metadata'] != null
          ? Map<String, String>.from(json['metadata'])
          : null,
      opts: json['options'] != null
          ? ObjectMetaOptions.fromJson(json['options'])
          : null,
    );
  }
}

class ObjectInfo {
  final String bucket;
  final String nuid;
  final int size;
  final DateTime modTime;
  final int chunks;
  final String digest;
  final bool deleted;
  final ObjectMeta meta;

  ObjectInfo({
    required this.bucket,
    required this.nuid,
    required this.size,
    required this.modTime,
    required this.chunks,
    required this.digest,
    required this.deleted,
    required this.meta,
  });

  Map<String, dynamic> toJson() {
    var map = meta.toJson();
    map['bucket'] = bucket;
    map['nuid'] = nuid;
    map['size'] = size;
    map['mtime'] = modTime.toIso8601String();
    map['chunks'] = chunks;
    map['digest'] = digest;
    map['deleted'] = deleted;
    return map;
  }

  factory ObjectInfo.fromJson(Map<String, dynamic> json) {
    return ObjectInfo(
      bucket: json['bucket'],
      nuid: json['nuid'],
      size: json['size'],
      modTime: DateTime.parse(json['mtime']),
      chunks: json['chunks'],
      digest: json['digest'] ?? '',
      deleted: json['deleted'] ?? false,
      meta: ObjectMeta.fromJson(json),
    );
  }
}

class ObjectStoreStatus {
  final StreamInfo streamInfo;
  final String bucket;

  ObjectStoreStatus(this.streamInfo, this.bucket);

  int get size => streamInfo.state.bytes;
  StorageType get storage => streamInfo.config.storage;
  int get replicas => streamInfo.config.replicas;
  bool get sealed => streamInfo.config.sealed;
  String get backingStore => 'JetStream';
}

abstract class ObjectWatcher {
  Stream<ObjectInfo?> get stream;
  Future<void> stop();
}

class _ObjectWatcherImpl implements ObjectWatcher {
  final ConsumeContext _ctx;
  final Stream<ObjectInfo?> _stream;

  _ObjectWatcherImpl(this._ctx, this._stream);

  @override
  Stream<ObjectInfo?> get stream => _stream;

  @override
  Future<void> stop() async {
    _ctx.stop();
  }
}

class ObjectStore {
  final JetStream _js;
  final String _name;
  final String _stream;

  ObjectStore(this._js, this._name, this._stream);

  static Future<ObjectStore> create(
      JetStream js, ObjectStoreConfig config) async {
    if (!_isValidBucketName(config.bucket)) {
      throw NatsError("Invalid bucket name");
    }
    var streamName = 'OBJ_${config.bucket}';
    var chunkSubj = '\$O.${config.bucket}.C.>';
    var metaSubj = '\$O.${config.bucket}.M.>';

    var sc = StreamConfig(
      name: streamName,
      description: config.description,
      subjects: [chunkSubj, metaSubj],
      maxAge: config.ttl ?? Duration.zero,
      maxBytes: config.maxBytes ?? -1,
      storage: config.storage,
      replicas: config.replicas,
      placement: config.placement,
      discard: DiscardPolicy.newPolicy,
      allowRollup: true,
      allowDirect: true,
      compression:
          config.compression ? StoreCompression.s2 : StoreCompression.none,
      metadata: config.metadata,
    );

    await js.addStream(sc);
    return ObjectStore(js, config.bucket, streamName);
  }

  static Future<ObjectStore> update(
      JetStream js, ObjectStoreConfig config) async {
    if (!_isValidBucketName(config.bucket)) {
      throw NatsError("Invalid bucket name");
    }
    var streamName = 'OBJ_${config.bucket}';
    var chunkSubj = '\$O.${config.bucket}.C.>';
    var metaSubj = '\$O.${config.bucket}.M.>';

    var sc = StreamConfig(
      name: streamName,
      description: config.description,
      subjects: [chunkSubj, metaSubj],
      maxAge: config.ttl ?? Duration.zero,
      maxBytes: config.maxBytes ?? -1,
      storage: config.storage,
      replicas: config.replicas,
      placement: config.placement,
      discard: DiscardPolicy.newPolicy,
      allowRollup: true,
      allowDirect: true,
      compression:
          config.compression ? StoreCompression.s2 : StoreCompression.none,
      metadata: config.metadata,
    );

    await js.updateStream(sc);
    return ObjectStore(js, config.bucket, streamName);
  }

  static Future<ObjectStore> createOrUpdate(
      JetStream js, ObjectStoreConfig config) async {
    try {
      return await create(js, config);
    } catch (e) {
      return await update(js, config);
    }
  }

  static Future<ObjectStore> bind(JetStream js, String bucket) async {
    if (!_isValidBucketName(bucket)) {
      throw NatsError("Invalid bucket name");
    }
    var streamName = 'OBJ_$bucket';
    await js.streamInfo(streamName);
    return ObjectStore(js, bucket, streamName);
  }

  String get bucket => _name;

  Future<ObjectInfo?> getInfo(String name, {bool showDeleted = false}) async {
    var metaSubj = '\$O.$_name.M.${base64Url.encode(utf8.encode(name))}';
    try {
      var msg = await _js.getLastMsg(_stream, metaSubj);
      var info = ObjectInfo.fromJson(jsonDecode(utf8.decode(msg.data)));
      if (!showDeleted && info.deleted) return null;
      return info;
    } catch (e) {
      return null; // Not found
    }
  }

  Future<ObjectInfo> put(ObjectMeta meta, Stream<List<int>> stream) async {
    var nuid = Nuid.nextGlobal();
    var chunkSubj = '\$O.$_name.C.$nuid';
    var chunkSize = meta.opts?.chunkSize ?? 128 * 1024;

    var output = AccumulatorSink<Digest>();
    var input = sha256.startChunkedConversion(output);

    int totalSize = 0;
    int chunkCount = 0;
    var buffer = BytesBuilder();

    await for (var data in stream) {
      buffer.add(data);
      while (buffer.length >= chunkSize) {
        // Extract chunk
        var currentBytes = buffer.toBytes();
        var chunk = currentBytes.sublist(0, chunkSize);
        var remaining = currentBytes.sublist(chunkSize);

        buffer = BytesBuilder();
        buffer.add(remaining);

        input.add(chunk);
        await _js.publish(chunkSubj, chunk);
        totalSize += chunk.length;
        chunkCount++;
      }
    }

    if (buffer.isNotEmpty) {
      var chunk = buffer.toBytes();
      input.add(chunk);
      await _js.publish(chunkSubj, chunk);
      totalSize += chunk.length;
      chunkCount++;
    }

    input.close();
    var digest = output.events.single;
    var digestStr = 'SHA-256=${base64Url.encode(digest.bytes)}';

    var info = ObjectInfo(
      bucket: _name,
      nuid: nuid,
      size: totalSize,
      modTime: DateTime.now().toUtc(),
      chunks: chunkCount,
      digest: digestStr,
      deleted: false,
      meta: meta,
    );

    await _publishMeta(info);

    return info;
  }

  Future<ObjectInfo> putBytes(String name, Uint8List data) async {
    return put(ObjectMeta(name), Stream.value(data));
  }

  Future<ObjectInfo> putString(String name, String data) async {
    return putBytes(name, Uint8List.fromList(utf8.encode(data)));
  }

  Future<ObjectInfo> putFile(File file, {ObjectMeta? meta}) async {
    meta ??= ObjectMeta(file.path.split(Platform.pathSeparator).last);
    return put(meta, file.openRead());
  }

  Future<void> getFile(String name, File file) async {
    var stream = await getStream(name);
    if (stream == null) throw NatsError("Object not found or deleted");
    var sink = file.openWrite();
    await sink.addStream(stream);
    await sink.close();
  }

  Future<Stream<List<int>>?> getStream(String name) async {
    var info = await getInfo(name);
    if (info == null || info.deleted) return null;

    if (info.meta.opts?.link != null) {
      var link = info.meta.opts!.link!;
      if (link.name.isEmpty) throw NatsError("Link is a bucket");

      if (link.bucket == _name) {
        return getStream(link.name);
      } else {
        // Different bucket
        var other = await ObjectStore.bind(_js, link.bucket);
        return other.getStream(link.name);
      }
    }

    var chunkSubj = '\$O.$_name.C.${info.nuid}';

    var config = ConsumerConfig(
      deliverPolicy: DeliverPolicy.all,
      ackPolicy: AckPolicy.none,
      filterSubject: chunkSubj,
    );

    var orderedConsumer = OrderedConsumer(_js.client, _stream, config);
    var controller = StreamController<List<int>>();

    int received = 0;
    ConsumeContext? ctx;

    // Digest verification
    var digestOutput = AccumulatorSink<Digest>();
    var digestInput = sha256.startChunkedConversion(digestOutput);

    ctx = orderedConsumer.consume((msg) {
      digestInput.add(msg.data);
      controller.add(msg.data);
      received += msg.data.length;
      if (received >= info.size) {
        digestInput.close();
        var computedDigest = digestOutput.events.single;
        var computedStr = 'SHA-256=${base64Url.encode(computedDigest.bytes)}';
        if (info.digest.isNotEmpty && computedStr != info.digest) {
          controller.addError(NatsError(
              'ObjectStore digest mismatch: expected ${info.digest}, got $computedStr'));
        }
        controller.close();
        ctx?.stop();
      }
    });

    controller.onCancel = () {
      ctx?.stop();
    };

    return controller.stream;
  }

  Future<Uint8List?> getBytes(String name) async {
    var stream = await getStream(name);
    if (stream == null) return null;

    var buffer = BytesBuilder();
    await for (var chunk in stream) {
      buffer.add(chunk);
    }
    return buffer.toBytes();
  }

  Future<String?> getString(String name) async {
    var bytes = await getBytes(name);
    if (bytes == null) return null;
    return utf8.decode(bytes);
  }

  Future<void> updateMeta(String name, ObjectMeta newMeta) async {
    var info = await getInfo(name);
    if (info == null) throw NatsError("Object not found");
    if (info.deleted)
      throw NatsError("Object deleted"); // nats.go returns ErrUpdateMetaDeleted

    if (name != newMeta.name) {
      var existing = await getInfo(newMeta.name);
      if (existing != null && !existing.deleted) {
        throw NatsError("Object name exists");
      }
    }

    // Update in place
    info.meta.name = newMeta.name;
    info.meta.description = newMeta.description;
    info.meta.headers = newMeta.headers;
    info.meta.metadata = newMeta.metadata;

    await _publishMeta(info);

    if (name != newMeta.name) {
      var oldMetaSubj = '\$O.$_name.M.${base64Url.encode(utf8.encode(name))}';
      await _js.purgeStream(_stream, subject: oldMetaSubj);
    }
  }

  Future<ObjectInfo> addLink(String name, ObjectInfo target) async {
    if (target.deleted) throw NatsError("Cannot link to deleted object");
    if (target.meta.opts?.link != null)
      throw NatsError("Cannot link to a link");

    var existing = await getInfo(name);
    if (existing != null && !existing.deleted)
      throw NatsError("Object name exists");

    var link = ObjectLink(target.bucket, target.meta.name);
    var meta = ObjectMeta(name, opts: ObjectMetaOptions(link: link));

    var info = ObjectInfo(
      bucket: _name,
      nuid: Nuid.nextGlobal(),
      size: 0,
      modTime: DateTime.now().toUtc(),
      chunks: 0,
      digest: '',
      deleted: false,
      meta: meta,
    );

    await _publishMeta(info);
    return info;
  }

  Future<ObjectInfo> addBucketLink(String name, ObjectStore bucket) async {
    var existing = await getInfo(name);
    if (existing != null && !existing.deleted)
      throw NatsError("Object name exists");

    var link = ObjectLink(bucket.bucket, '');
    var meta = ObjectMeta(name, opts: ObjectMetaOptions(link: link));

    var info = ObjectInfo(
      bucket: _name,
      nuid: Nuid.nextGlobal(),
      size: 0,
      modTime: DateTime.now().toUtc(),
      chunks: 0,
      digest: '',
      deleted: false,
      meta: meta,
    );

    await _publishMeta(info);
    return info;
  }

  Future<void> seal() async {
    var info = await _js.streamInfo(_stream);
    var config = info.config;
    config.sealed = true;
    await _js.updateStream(config);
  }

  Future<void> delete(String name) async {
    var info = await getInfo(name, showDeleted: true);
    if (info == null) throw NatsError("Object not found");

    var newInfo = ObjectInfo(
      bucket: info.bucket,
      nuid: info.nuid,
      size: 0,
      modTime: DateTime.now().toUtc(),
      chunks: 0,
      digest: '',
      deleted: true,
      meta: info.meta,
    );

    await _publishMeta(newInfo);

    var chunkSubj = '\$O.$_name.C.${info.nuid}';
    await _js.purgeStream(_stream, subject: chunkSubj);
  }

  Future<ObjectWatcher> watch(
      {bool ignoreDeletes = false, bool includeHistory = false}) async {
    var config = ConsumerConfig(
      deliverPolicy:
          includeHistory ? DeliverPolicy.all : DeliverPolicy.lastPerSubject,
      ackPolicy: AckPolicy.none,
      filterSubject: '\$O.$_name.M.>',
    );

    var orderedConsumer = OrderedConsumer(_js.client, _stream, config);
    var controller = StreamController<ObjectInfo?>();

    bool initDone = false;

    var ctx = orderedConsumer.consume((msg) {
      try {
        var info = ObjectInfo.fromJson(jsonDecode(utf8.decode(msg.data)));
        info.meta.opts =
            null; // Reset opts if needed or not? nats.go unmarshals.

        if (ignoreDeletes && info.deleted) {
          if (!initDone && msg.metadata.pending == 0) {
            initDone = true;
            controller.add(null);
          }
          return;
        }

        controller.add(info);

        if (!initDone && msg.metadata.pending == 0) {
          initDone = true;
          controller.add(null);
        }
      } catch (e) {
        // Ignore malformed meta
      }
    });

    return _ObjectWatcherImpl(ctx, controller.stream);
  }

  Future<List<ObjectInfo>> list({bool showDeleted = false}) async {
    var watcher = await watch(ignoreDeletes: !showDeleted);
    var list = <ObjectInfo>[];
    var completer = Completer<List<ObjectInfo>>();

    watcher.stream.listen((info) {
      if (info == null) {
        if (!completer.isCompleted) completer.complete(list);
        watcher.stop();
      } else {
        list.add(info);
      }
    }, onError: (e) {
      if (!completer.isCompleted) completer.completeError(e);
    });

    return completer.future;
  }

  Future<ObjectStoreStatus> status() async {
    var info = await _js.streamInfo(_stream);
    return ObjectStoreStatus(info, _name);
  }

  Future<void> _publishMeta(ObjectInfo info) async {
    var metaSubj =
        '\$O.$_name.M.${base64Url.encode(utf8.encode(info.meta.name))}';
    var headers = {
      'Nats-Rollup': ['sub']
    };
    await _js.publish(
        metaSubj, Uint8List.fromList(utf8.encode(jsonEncode(info.toJson()))),
        headers: headers);
  }

  static bool _isValidBucketName(String bucket) {
    if (bucket.isEmpty) return false;
    return RegExp(r'^[a-zA-Z0-9_-]+$').hasMatch(bucket);
  }
}
