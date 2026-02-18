import 'dart:async';
import 'dart:convert';
import 'dart:typed_data';

import 'client.dart';
import 'common.dart';
import 'types.dart';
import 'jetstream/types.dart';
import 'jetstream/management.dart';
import 'jetstream/consumer.dart';
import 'nuid.dart';
import 'kv.dart';
import 'object.dart';

export 'jetstream/types.dart';
export 'jetstream/consumer.dart';
export 'jetstream/message.dart';

class JetStream {
  final Client _nc;
  final String _prefix;
  final Duration _timeout;
  final int maxPendingAcks;
  final int publishRetryAttempts;
  final Duration publishRetryWait;
  final MsgErrHandler? asyncErrHandler;
  final ClientTrace? trace;
  late final StreamManager _manager;

  Client get client => _nc;

  /// Extract domain from prefix, if set via `JetStream.withDomain`.
  String? get domain {
    const std = '\$JS.API';
    if (_prefix == std) return null;
    // Format: $JS.<domain>.API
    if (_prefix.startsWith('\$JS.') && _prefix.endsWith('.API')) {
      return _prefix.substring(4, _prefix.length - 4);
    }
    return null;
  }

  JetStream(this._nc, {
    String prefix = '\$JS.API',
    Duration timeout = const Duration(seconds: 5),
    this.maxPendingAcks = 4000,
    this.publishRetryAttempts = 2,
    this.publishRetryWait = const Duration(milliseconds: 250),
    this.asyncErrHandler,
    this.trace,
  })  : _prefix = prefix,
        _timeout = timeout {
    _manager = StreamManager(_nc, prefix: _prefix, timeout: _timeout, trace: trace);
  }

  /// Creates a JetStream instance scoped to a specific domain.
  factory JetStream.withDomain(Client nc, String domain, {
    Duration timeout = const Duration(seconds: 5),
    int maxPendingAcks = 4000,
    int publishRetryAttempts = 2,
    Duration publishRetryWait = const Duration(milliseconds: 250),
    MsgErrHandler? asyncErrHandler,
    ClientTrace? trace,
  }) {
    return JetStream(nc,
      prefix: '\$JS.$domain.API',
      timeout: timeout,
      maxPendingAcks: maxPendingAcks,
      publishRetryAttempts: publishRetryAttempts,
      publishRetryWait: publishRetryWait,
      asyncErrHandler: asyncErrHandler,
      trace: trace,
    );
  }

  // Management Delegates
  Future<StreamInfo> addStream(StreamConfig config) =>
      _manager.addStream(config);
  Future<StreamInfo> updateStream(StreamConfig config) =>
      _manager.updateStream(config);
  Future<bool> deleteStream(String name) => _manager.deleteStream(name);
  Future<StreamInfo> streamInfo(String name) => _manager.streamInfo(name);

  Future<StreamInfo> createOrUpdateStream(StreamConfig config) =>
      _manager.createOrUpdateStream(config);
  Future<List<StreamInfo>> listStreams({String? subject}) =>
      _manager.listStreams(subject: subject);
  Future<List<String>> streamNames({String? subject}) =>
      _manager.streamNames(subject: subject);
  Future<String> streamNameBySubject(String subject) =>
      _manager.streamNameBySubject(subject);

  // Consumer Management Delegates
  Future<ConsumerInfo> addConsumer(String stream, ConsumerConfig config) =>
      _manager.addConsumer(stream, config);
  Future<ConsumerInfo> updateConsumer(String stream, ConsumerConfig config) =>
      _manager.updateConsumer(stream, config);
  Future<ConsumerInfo> createOrUpdateConsumer(
          String stream, ConsumerConfig config) =>
      _manager.createOrUpdateConsumer(stream, config);

  Future<ConsumerInfo> createPushConsumer(
      String stream, ConsumerConfig config) {
    if (config.deliverSubject == null || config.deliverSubject!.isEmpty) {
      throw Exception('Push consumer requires deliverSubject');
    }
    return addConsumer(stream, config);
  }

  Future<ConsumerInfo> updatePushConsumer(
      String stream, ConsumerConfig config) {
    if (config.deliverSubject == null || config.deliverSubject!.isEmpty) {
      throw Exception('Push consumer requires deliverSubject');
    }
    return updateConsumer(stream, config);
  }

  Future<ConsumerInfo> consumerInfo(String stream, String consumer) =>
      _manager.consumerInfo(stream, consumer);
  Future<bool> deleteConsumer(String stream, String consumer) =>
      _manager.deleteConsumer(stream, consumer);
  Future<ConsumerPauseResponse> pauseConsumer(
          String stream, String consumer, DateTime pauseUntil) =>
      _manager.pauseConsumer(stream, consumer, pauseUntil);
  Future<ConsumerPauseResponse> resumeConsumer(
          String stream, String consumer) =>
      _manager.resumeConsumer(stream, consumer);

  Future<List<ConsumerInfo>> listConsumers(String stream) =>
      _manager.listConsumers(stream);
  Future<List<String>> consumerNames(String stream) =>
      _manager.consumerNames(stream);

  Future<Consumer> orderedConsumer(String stream,
      {OrderedConsumerConfig? config}) async {
    config ??= OrderedConsumerConfig();
    var cc = ConsumerConfig(
      name: config.namePrefix,
      filterSubject: config.filterSubject,
      filterSubjects: config.filterSubjects,
      deliverPolicy: config.deliverPolicy,
      optStartSeq: config.optStartSeq,
      optStartTime: config.optStartTime,
      replayPolicy: config.replayPolicy,
      inactiveThreshold: config.inactiveThreshold,
      headersOnly: config.headersOnly,
    );
    return OrderedConsumer(_nc, stream, cc);
  }

  Future<bool> unpinConsumer(String stream, String consumer, String group) =>
      _manager.unpinConsumer(stream, consumer, group);

  // Account Info
  Future<AccountInfo> accountInfo() => _manager.accountInfo();

  // KV & ObjectStore
  Future<KeyValue> keyValue(String bucket) => KeyValue.bind(this, bucket);
  Future<KeyValue> createKeyValue(KeyValueConfig config) =>
      KeyValue.createBucket(this, config);
  Future<KeyValue> updateKeyValue(KeyValueConfig config) =>
      KeyValue.updateBucket(this, config);
  Future<KeyValue> createOrUpdateKeyValue(KeyValueConfig config) =>
      KeyValue.createOrUpdateBucket(this, config);

  Future<ObjectStore> objectStore(String bucket) =>
      ObjectStore.bind(this, bucket);
  Future<ObjectStore> createObjectStore(ObjectStoreConfig config) =>
      ObjectStore.create(this, config);
  Future<ObjectStore> updateObjectStore(ObjectStoreConfig config) =>
      ObjectStore.update(this, config);
  Future<ObjectStore> createOrUpdateObjectStore(ObjectStoreConfig config) =>
      ObjectStore.createOrUpdate(this, config);

  Future<List<KeyValueStatus>> keyValueStores() async {
    var names = await keyValueStoreNames();
    var list = <KeyValueStatus>[];
    for (var name in names) {
      list.add(await (await keyValue(name)).status());
    }
    return list;
  }

  Future<List<ObjectStoreStatus>> objectStores() async {
    var names = await objectStoreNames();
    var list = <ObjectStoreStatus>[];
    for (var name in names) {
      list.add(await (await objectStore(name)).status());
    }
    return list;
  }

  Future<bool> deleteKeyValue(String bucket) {
    if (!_isValidBucketName(bucket)) throw NatsError("Invalid bucket name");
    return _manager.deleteStream('KV_$bucket');
  }

  Future<bool> deleteObjectStore(String bucket) {
    if (!_isValidBucketName(bucket)) throw NatsError("Invalid bucket name");
    return _manager.deleteStream('OBJ_$bucket');
  }

  bool _isValidBucketName(String bucket) {
    if (bucket.isEmpty) return false;
    return RegExp(r'^[a-zA-Z0-9_-]+$').hasMatch(bucket);
  }

  Future<List<String>> keyValueStoreNames() async {
    return _manager.keyValueStoreNames();
  }

  Future<List<String>> objectStoreNames() async {
    return _manager.objectStoreNames();
  }

  // Message Access Delegates
  Future<StoredMsg> getMsg(String stream, int seq) =>
      _manager.getMsg(stream, seq);
  Future<StoredMsg> getLastMsg(String stream, String subject) =>
      _manager.getLastMsg(stream, subject);
  Future<bool> deleteMsg(String stream, int seq) =>
      _manager.deleteMsg(stream, seq);
  Future<bool> secureDeleteMsg(String stream, int seq) =>
      _manager.secureDeleteMsg(stream, seq);
  Future<bool> purgeStream(String stream,
          {String? subject, int? keep, int? seq}) =>
      _manager.purgeStream(stream, subject: subject, keep: keep, seq: seq);

  final Map<String, Completer<PubAck>> _pendingAcks = {};
  StreamSubscription? _ackSub;
  String? _ackReplyPrefix;
  Completer<void>? _spaceSignal;
  Completer<void>? _drainSignal;

  int get publishAsyncPending => _pendingAcks.length;

  void cleanupPublisher() {
    _ackSub?.cancel();
    _ackSub = null;
    _ackReplyPrefix = null;

    for (var completer in _pendingAcks.values) {
      if (!completer.isCompleted) {
        completer.completeError(Exception('JetStream publisher cleaned up'));
      }
    }
    _pendingAcks.clear();

    if (_drainSignal != null && !_drainSignal!.isCompleted) {
      _drainSignal!.complete();
    }
    _drainSignal = null;
  }

  Future<void> publishComplete() {
    if (_pendingAcks.isEmpty) return Future.value();
    if (_drainSignal == null || _drainSignal!.isCompleted) {
      _drainSignal = Completer<void>();
    }
    return _drainSignal!.future;
  }

  void _initPublisher() {
    if (_ackSub != null) return;

    _ackReplyPrefix = '_INBOX.${Nuid.nextGlobal()}.';
    _ackSub = _nc.subscribe('$_ackReplyPrefix*').listen((msg) {
      if (_ackReplyPrefix == null) return;
      if (msg.subject.length <= _ackReplyPrefix!.length) return;

      var id = msg.subject.substring(_ackReplyPrefix!.length);
      var completer = _pendingAcks.remove(id);
      if (completer != null) {
        // Detect 503 / no-responders status
        if (msg.isNoResponders || msg.statusCode == 503) {
          completer.completeError(errNoResponders);
        } else {
          try {
            completer.complete(_parsePubAck(msg.data));
          } catch (e) {
            completer.completeError(e);
          }
        }
      }

      if (_pendingAcks.length < maxPendingAcks &&
          _spaceSignal != null &&
          !_spaceSignal!.isCompleted) {
        _spaceSignal!.complete();
      }

      if (_pendingAcks.isEmpty &&
          _drainSignal != null &&
          !_drainSignal!.isCompleted) {
        _drainSignal!.complete();
      }
    });
  }

  Future<void> _waitForSpace() async {
    if (_spaceSignal == null || _spaceSignal!.isCompleted) {
      _spaceSignal = Completer<void>();
    }
    return _spaceSignal!.future;
  }

  /// Publishes a message to a stream and waits for an acknowledgement.
  /// Retries on no-responders (503) up to [publishRetryAttempts] times.
  Future<PubAck> publish(String subject, Uint8List data,
      {Map<String, List<String>>? headers, PubOpts? opts}) async {
    Object? lastError;
    for (int attempt = 0; attempt <= publishRetryAttempts; attempt++) {
      try {
        return await _publishOnce(subject, data, headers: headers, opts: opts);
      } catch (e) {
        lastError = e;
        if (e == errNoResponders && attempt < publishRetryAttempts) {
          await Future.delayed(publishRetryWait);
          continue;
        }
        // Invoke async error handler on failure
        if (asyncErrHandler != null) {
          var msg = Msg(subject: subject, data: data, headers: headers);
          asyncErrHandler!(msg, e);
        }
        rethrow;
      }
    }
    throw lastError!;
  }

  Future<PubAck> _publishOnce(String subject, Uint8List data,
      {Map<String, List<String>>? headers, PubOpts? opts}) async {
    _initPublisher();

    while (_pendingAcks.length >= maxPendingAcks) {
      await _waitForSpace();
    }

    var id = Nuid.nextGlobal();
    var completer = Completer<PubAck>();
    _pendingAcks[id] = completer;

    var effectiveHeaders = headers ?? {};
    if (opts != null) {
      effectiveHeaders = {...effectiveHeaders, ...opts.headers};
    }

    var reply = '$_ackReplyPrefix$id';
    _nc.publish(subject, data, replyTo: reply, headers: effectiveHeaders);

    return completer.future.timeout(_timeout, onTimeout: () {
      _pendingAcks.remove(id);
      if (asyncErrHandler != null) {
        var msg = Msg(subject: subject, data: data, headers: headers);
        asyncErrHandler!(msg, TimeoutException("Publish Ack Timeout"));
      }
      throw TimeoutException("Publish Ack Timeout");
    });
  }

  Future<PubAck> publishString(String subject, String str,
      {Map<String, List<String>>? headers, PubOpts? opts}) {
    return publish(subject, Uint8List.fromList(utf8.encode(str)),
        headers: headers, opts: opts);
  }

  PubAck _parsePubAck(Uint8List data) {
    var str = utf8.decode(data);
    if (str.startsWith('-ERR')) {
      throw Exception('JetStream Publish Error: $str');
    }
    try {
      var map = jsonDecode(str);
      return PubAck.fromJson(map);
    } catch (e) {
      throw Exception('Failed to parse PubAck: $str');
    }
  }

  /// Creates a PullConsumer for a given consumer.
  Future<PullConsumer> pullSubscribe(String stream, String consumer) async {
    var info = await _manager.consumerInfo(stream, consumer);
    return PullConsumer(_nc, stream, consumer, info);
  }

  /// Retrieves an existing consumer.
  Future<Consumer> getConsumer(String stream, String consumer) async {
    var info = await _manager.consumerInfo(stream, consumer);

    if (info.config.deliverSubject != null &&
        info.config.deliverSubject!.isNotEmpty) {
      // Push Consumer Handle
      return PushConsumer(_nc, stream, consumer, info);
    } else {
      // Pull Consumer Handle
      return PullConsumer(_nc, stream, consumer, info);
    }
  }

  /// Deprecated: simple fetch without subscription object.
  Stream<Msg> fetch(String stream, String consumer,
      {int batch = 10, Duration expires = const Duration(seconds: 5)}) {
    var inbox = '_INBOX.${Nuid.nextGlobal()}';
    String subject = '$_prefix.CONSUMER.MSG.NEXT.$stream.$consumer';
    var controller = StreamController<Msg>();

    var subStream = _nc.subscribe(inbox);
    int received = 0;

    StreamSubscription? sub;
    sub = subStream.listen((msg) {
      controller.add(msg);
      received++;
      if (received >= batch) {
        sub?.cancel();
        controller.close();
      }
    });

    var payload = {
      'batch': batch,
      'expires': expires.inMicroseconds * 1000,
    };

    _nc.publish(subject, Uint8List.fromList(utf8.encode(jsonEncode(payload))),
        replyTo: inbox);

    return controller.stream;
  }

  /// Returns a handle to a stream.
  JsStream stream(String name) {
    return JsStream(this, name);
  }
}

class JsStream {
  final JetStream _js;
  final String name;

  JsStream(this._js, this.name);

  Future<StreamInfo> info() => _js.streamInfo(name);
  Future<StreamInfo> get cachedInfo => _js.streamInfo(name);

  Future<bool> purge({String? subject, int? keep, int? seq}) =>
      _js.purgeStream(name, subject: subject, keep: keep, seq: seq);

  Future<StoredMsg> getMsg(int seq) => _js.getMsg(name, seq);
  Future<bool> deleteMsg(int seq) => _js.deleteMsg(name, seq);
  Future<bool> secureDeleteMsg(int seq) => _js.secureDeleteMsg(name, seq);

  Future<Consumer> consumer(String consumer) => _js.getConsumer(name, consumer);

  Future<Consumer> createConsumer(ConsumerConfig config) async {
    var info = await _js.addConsumer(name, config);
    if (info.config.deliverSubject != null &&
        info.config.deliverSubject!.isNotEmpty) {
      return PushConsumer(_js.client, name, info.name, info);
    }
    return PullConsumer(_js.client, name, info.name, info);
  }

  Future<Consumer> updateConsumer(ConsumerConfig config) async {
    var info = await _js.updateConsumer(name, config);
    if (info.config.deliverSubject != null &&
        info.config.deliverSubject!.isNotEmpty) {
      return PushConsumer(_js.client, name, info.name, info);
    }
    return PullConsumer(_js.client, name, info.name, info);
  }

  Future<Consumer> createOrUpdateConsumer(ConsumerConfig config) async {
    try {
      return await createConsumer(config);
    } catch (e) {
      return await updateConsumer(config);
    }
  }

  Future<Consumer> orderedConsumer(OrderedConsumerConfig config) =>
      _js.orderedConsumer(name, config: config);

  Future<bool> deleteConsumer(String consumer) =>
      _js.deleteConsumer(name, consumer);

  Future<bool> unpinConsumer(String consumer, String group) =>
      _js.unpinConsumer(name, consumer, group);
}
