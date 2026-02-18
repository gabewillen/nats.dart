import 'dart:async';
import 'dart:convert';
import 'dart:typed_data';

import '../client.dart';
import '../common.dart';
import '../jetstream.dart';
import '../nuid.dart';

class PullConsumeOptions {
  final int maxMessages;
  final int maxBytes;
  final Duration expires;
  final Duration? idleHeartbeat;
  final int thresholdMessages;
  final int thresholdBytes;
  final int stopAfter;
  final void Function(ConsumeContext ctx, Object error)? consumeErrorHandler;

  const PullConsumeOptions({
    this.maxMessages = 100,
    this.maxBytes = 0,
    this.expires = const Duration(seconds: 30),
    this.idleHeartbeat,
    this.thresholdMessages = 0,
    this.thresholdBytes = 0,
    this.stopAfter = 0,
    this.consumeErrorHandler,
  });
}

abstract class Consumer {
  ConsumerInfo get cachedInfo;
  Future<ConsumerInfo> info();
}

abstract class ConsumeContext {
  void stop();
  Future<void> drain();
  Future<void> get closed;
}

class PushConsumer implements Consumer {
  final Client _nc;
  final String streamName;
  final String consumerName;
  ConsumerInfo _info;

  PushConsumer(this._nc, this.streamName, this.consumerName, this._info);

  @override
  ConsumerInfo get cachedInfo => _info;

  @override
  Future<ConsumerInfo> info() async {
    var subject = '\$JS.API.CONSUMER.INFO.$streamName.$consumerName';
    var msg = await _nc.request(subject, Uint8List(0));
    var response = jsonDecode(utf8.decode(msg.data));
    if (response['error'] != null)
      throw Exception(
          'Consumer Info Error: ${response['error']['description']}');
    _info = ConsumerInfo.fromJson(response);
    return _info;
  }

  Future<PushSubscription> consume(void Function(Msg msg) handler) async {
    if (_info.config.deliverSubject == null) {
      throw Exception("Push Consumer requires deliver_subject");
    }
    var sub = _nc.subscribe(_info.config.deliverSubject!,
        queueGroup: _info.config.deliverGroup);
    var controller = StreamController<Msg>();
    var streamSub = sub.listen((msg) => controller.add(msg));

    var pushSub = PushSubscription(_nc, streamSub, controller, _info);
    // Wire up handler
    pushSub.stream.listen(handler);
    return pushSub;
  }
}

class PushSubscription implements ConsumeContext {
  final Client _nc;
  final StreamSubscription<Msg> _sub;
  final StreamController<Msg> _controller;
  ConsumerInfo _info;
  Timer? _hbTimer;
  final Completer<void> _closedCompleter = Completer<void>();

  PushSubscription(this._nc, this._sub, this._controller, this._info) {
    _init();
  }

  void _init() {
    if (_info.config.heartbeat != null &&
        _info.config.heartbeat! > Duration.zero) {
      _resetHeartbeatTimer();
    }
    _sub.onData(_handleMessage);
  }

  void _handleMessage(Msg msg) {
    if (_info.config.heartbeat != null) {
      _resetHeartbeatTimer();
    }

    if (msg.isIdleHeartbeat) {
      if (msg.reply != null && msg.reply!.isNotEmpty) {
        _nc.publish(msg.reply!, Uint8List(0));
      }
      return;
    }

    _controller.add(msg);
  }

  void _resetHeartbeatTimer() {
    _hbTimer?.cancel();
    var interval = _info.config.heartbeat!;
    var timeout = interval * 2;

    _hbTimer = Timer(timeout, () {
      _controller.addError(Exception("Consumer Heartbeat Timeout"));
      stop();
    });
  }

  Stream<Msg> get stream => _controller.stream;

  @override
  void stop() {
    _hbTimer?.cancel();
    _sub.cancel();
    _controller.close();
    if (!_closedCompleter.isCompleted) _closedCompleter.complete();
  }

  @override
  Future<void> drain() async {
    _hbTimer?.cancel();
    await _controller.close();
    await _sub.cancel();
    if (!_closedCompleter.isCompleted) _closedCompleter.complete();
  }

  @override
  Future<void> get closed => _closedCompleter.future;
}

class PullConsumer implements Consumer {
  final Client _nc;
  final String streamName;
  final String consumerName;
  ConsumerInfo _info;

  PullConsumer(this._nc, this.streamName, this.consumerName, this._info);

  @override
  ConsumerInfo get cachedInfo => _info;

  @override
  Future<ConsumerInfo> info() async {
    var subject = '\$JS.API.CONSUMER.INFO.$streamName.$consumerName';
    var msg = await _nc.request(subject, Uint8List(0));
    var response = jsonDecode(utf8.decode(msg.data));
    if (response['error'] != null) {
      throw Exception(
          'Consumer Info Error: ${response['error']['description']}');
    }
    _info = ConsumerInfo.fromJson(response);
    return _info;
  }

  Stream<Msg> fetch(
      {int batch = 1,
      int? maxBytes,
      Duration timeout = const Duration(seconds: 5),
      bool noWait = false}) {
    var controller = StreamController<Msg>();
    var inbox = '_INBOX.${Nuid.nextGlobal()}';

    var sub = _nc.subscribe(inbox);
    int received = 0;
    int receivedBytes = 0;
    bool done = false;

    StreamSubscription<Msg>? streamSub;
    Timer? hbTimer;

    int effectiveBatch = batch;
    if (maxBytes != null && maxBytes > 0 && batch == 1) {
      effectiveBatch = 1000000;
    }

    void complete([Object? error]) {
      if (!done) {
        done = true;
        hbTimer?.cancel();
        streamSub?.cancel();
        if (error != null) {
          controller.addError(error);
        }
        controller.close();
      }
    }

    Duration? hbInterval;
    if (timeout > const Duration(seconds: 10)) {
      hbInterval = const Duration(seconds: 5);
    }

    void resetHb() {
      if (hbInterval == null) return;
      hbTimer?.cancel();
      hbTimer = Timer(hbInterval * 2, () {
        complete(Exception("Fetch Heartbeat Timeout"));
      });
    }

    streamSub = sub.listen((msg) {
      resetHb();

      if (msg.isIdleHeartbeat) {
        return;
      }
      if (msg.statusCode == 404 || msg.statusCode == 408) {
        complete();
        return;
      }

      controller.add(msg);
      received++;
      receivedBytes += msg.data.length; // Payload size

      if (received >= effectiveBatch) {
        complete();
      } else if (maxBytes != null &&
          maxBytes > 0 &&
          receivedBytes >= maxBytes) {
        complete();
      }
    });

    resetHb();

    var subject = '\$JS.API.CONSUMER.MSG.NEXT.$streamName.$consumerName';
    var payload = {
      'batch': effectiveBatch,
      if (maxBytes != null) 'max_bytes': maxBytes,
      'no_wait': noWait,
      'expires': timeout.inMicroseconds * 1000,
      if (hbInterval != null)
        'idle_heartbeat': hbInterval.inMicroseconds * 1000,
    };

    _nc.publishString(subject, jsonEncode(payload), replyTo: inbox);

    Future.delayed(timeout + const Duration(seconds: 1), () {
      if (!done) complete();
    });

    return controller.stream;
  }

  ConsumeContext consume(void Function(Msg msg) handler,
      {PullConsumeOptions options = const PullConsumeOptions()}) {
    var worker = _PullSubscription(_nc, streamName, consumerName, options);
    worker.handler = handler;
    worker.start();
    return worker;
  }

  Stream<Msg> messages(
      {PullConsumeOptions options = const PullConsumeOptions()}) {
    var controller = StreamController<Msg>();
    var worker = _PullSubscription(_nc, streamName, consumerName, options);

    worker.handler = (msg) {
      controller.add(msg);
    };

    controller.onListen = () {
      worker.start();
    };

    controller.onCancel = () {
      worker.stop();
    };

    return controller.stream;
  }

  Stream<Msg> fetchBytes(int maxBytes,
      {Duration timeout = const Duration(seconds: 5)}) {
    return fetch(batch: 1, maxBytes: maxBytes, timeout: timeout);
  }

  Stream<Msg> fetchNoWait(int batch,
      {int? maxBytes, Duration timeout = const Duration(seconds: 5)}) {
    return fetch(
        batch: batch, maxBytes: maxBytes, timeout: timeout, noWait: true);
  }

  Future<Msg> next({Duration timeout = const Duration(seconds: 5)}) async {
    var stream = fetch(batch: 1, timeout: timeout);
    try {
      return await stream.first;
    } catch (e) {
      throw Exception("No message received within timeout");
    }
  }
}

class _Cursor {
  int streamSeq = 0;
  int deliverSeq = 0;
}

class OrderedConsumer implements Consumer {
  final Client _nc;
  final String streamName;
  final ConsumerConfig config;
  ConsumerInfo? _currentInfo;

  // State
  _Cursor _cursor = _Cursor();
  int _serial = 0;
  ConsumeContext? _currentSub;
  String? _currentConsumerName;
  bool _resetInProgress = false;

  OrderedConsumer(this._nc, this.streamName, this.config);

  @override
  ConsumerInfo get cachedInfo =>
      _currentInfo ??
      ConsumerInfo(
          stream: streamName,
          name: 'Ordered',
          config: config,
          created: DateTime.now(),
          ts: DateTime.now());

  @override
  Future<ConsumerInfo> info() async {
    // If we have a running consumer, query it.
    if (_currentConsumerName != null) {
      var subject = '\$JS.API.CONSUMER.INFO.$streamName.$_currentConsumerName';
      try {
        var msg = await _nc.request(subject, Uint8List(0));
        var response = jsonDecode(utf8.decode(msg.data));
        if (response['error'] == null) {
          _currentInfo = ConsumerInfo.fromJson(response);
          return _currentInfo!;
        }
      } catch (_) {}
    }
    return cachedInfo;
  }

  ConsumeContext consume(void Function(Msg msg) handler,
      {PullConsumeOptions options = const PullConsumeOptions()}) {
    if (_currentSub != null) {
      throw Exception(
          "OrderedConsumer does not support concurrent consume calls");
    }

    var sub = _OrderedSubscription(this, handler, options);
    _currentSub = sub;
    sub.start();
    return sub;
  }

  // Internal Reset Logic
  Future<void> _reset(_OrderedSubscription sub) async {
    if (_resetInProgress) return;
    _resetInProgress = true;

    try {
      print("OrderedConsumer: Resetting...");

      // 1. Stop current internal sub (but not the _OrderedSubscription itself)
      sub.stopInternal();

      // 2. Delete old consumer if exists
      if (_currentConsumerName != null) {
        var oldName = _currentConsumerName!;
        try {
          _nc.request(
              '\$JS.API.CONSUMER.DELETE.$streamName.$oldName', Uint8List(0),
              timeout: Duration(seconds: 1));
        } catch (_) {}
        _currentConsumerName = null;
      }

      // 3. Prepare new config
      _serial++;
      _cursor.deliverSeq = 0; // Reset deliver seq for new consumer

      var nextSeq = _cursor.streamSeq + 1;
      if (_cursor.streamSeq == 0) {
        if (config.optStartSeq != null && config.optStartSeq! > 0) {
          nextSeq = config.optStartSeq!;
        } else {
          nextSeq = 1; // Default to 1 (start) or handle other policies?
          // If DeliverLast, we should have set OptStartSeq in initial setup?
          // Or we trust server defaults if it's the *very first* time.
          // But here we are resetting. If we haven't received anything yet (streamSeq=0),
          // we should probably start from beginning or original config.

          // For simplicity, if we never got a message, we retry original config approach.
          if (config.deliverPolicy == DeliverPolicy.last) {
            // We can't easily replicate 'Last' without querying stream.
            // But if we are resetting, maybe we failed to get first message?
          }
        }
      }

      var newName =
          '${config.name ?? "ordered"}_${_serial}_${Nuid.nextGlobal()}';
      // Use standard ephemeral config pattern
      var newConfig = ConsumerConfig(
        name: newName,
        deliverPolicy: DeliverPolicy.byStartSequence,
        optStartSeq: nextSeq,
        ackPolicy: AckPolicy.none,
        memoryStorage: true,
        replicas: 1,
        headersOnly: config.headersOnly,
        inactiveThreshold: Duration(minutes: 5),
        filterSubject: config.filterSubject,
      );

      // 4. Create Consumer
      var subject = '\$JS.API.CONSUMER.CREATE.$streamName.$newName';
      var payload =
          jsonEncode({'stream_name': streamName, 'config': newConfig.toJson()});

      var msg =
          await _nc.request(subject, Uint8List.fromList(utf8.encode(payload)));
      var resp = jsonDecode(utf8.decode(msg.data));
      if (resp['error'] != null) {
        throw Exception("Create failed: ${resp['error']}");
      }
      var info = ConsumerInfo.fromJson(resp);
      _currentConsumerName = info.name;
      _currentInfo = info;

      // 5. Start PullConsumer on new consumer
      var pullConsumer = PullConsumer(_nc, streamName, info.name, info);

      // Wrap options to intercept errors
      var wrappedOptions = PullConsumeOptions(
          maxMessages: sub.options.maxMessages,
          maxBytes: sub.options.maxBytes,
          expires: sub.options.expires,
          idleHeartbeat: sub.options.idleHeartbeat ?? Duration(seconds: 5),
          thresholdMessages: sub.options.thresholdMessages,
          thresholdBytes: sub.options.thresholdBytes,
          stopAfter: sub.options.stopAfter,
          consumeErrorHandler: (ctx, err) {
            // Check for heartbeat errors or gaps
            if (err.toString().contains("Heartbeat")) {
              _reset(sub);
            } else if (sub.options.consumeErrorHandler != null) {
              sub.options.consumeErrorHandler!(ctx, err);
            }
          });

      // We need to inject the handler that checks sequences.
      // _OrderedSubscription.handler already does that?
      // No, we need to pass the *internal* handler that wraps the user handler.

      var ctx =
          pullConsumer.consume(sub._handleMessage, options: wrappedOptions);
      sub.setInternal(ctx);
    } catch (e) {
      print("OrderedConsumer reset failed: $e. Retrying...");
      // Simple backoff
      await Future.delayed(Duration(seconds: 2));
      _reset(sub);
    } finally {
      _resetInProgress = false;
    }
  }
}

class _OrderedSubscription implements ConsumeContext {
  final OrderedConsumer owner;
  final void Function(Msg) userHandler;
  final PullConsumeOptions options;

  ConsumeContext? _internalCtx;
  bool _stopped = false;
  final Completer<void> _closedCompleter = Completer<void>();

  _OrderedSubscription(this.owner, this.userHandler, this.options);

  void start() {
    owner._reset(this);
  }

  void setInternal(ConsumeContext ctx) {
    _internalCtx = ctx;
  }

  void stopInternal() {
    _internalCtx?.stop();
    _internalCtx = null;
  }

  void _handleMessage(Msg msg) {
    if (_stopped) return;

    if (msg.isIdleHeartbeat) return;

    try {
      var meta = msg.metadata;
      var dseq = meta.consumerSeq;

      if (dseq != owner._cursor.deliverSeq + 1) {
        print(
            "OrderedConsumer: Seq mismatch. Expected ${owner._cursor.deliverSeq + 1}, got $dseq. Resetting.");
        owner._reset(this);
        return;
      }

      owner._cursor.deliverSeq = dseq;
      owner._cursor.streamSeq = meta.streamSeq;

      userHandler(msg);
    } catch (e) {
      // If we can't parse metadata, assume it's not a JS message or something wrong.
      // Reset safe?
      print("OrderedConsumer: Error processing message: $e");
      owner._reset(this);
    }
  }

  @override
  void stop() {
    _stopped = true;
    stopInternal();
    owner._currentSub = null;
    if (!_closedCompleter.isCompleted) _closedCompleter.complete();
  }

  @override
  Future<void> drain() async {
    if (_internalCtx != null) {
      await _internalCtx!.drain();
    }
    _stopped = true;
    owner._currentSub = null;
    if (!_closedCompleter.isCompleted) _closedCompleter.complete();
  }

  @override
  Future<void> get closed => _closedCompleter.future;
}

class _PullSubscription implements ConsumeContext {
  final Client _nc;
  final String stream;
  final String consumer;
  final PullConsumeOptions options;
  final String _inbox;

  bool isStopped = false;
  bool _draining = false;
  StreamSubscription? _sub;
  Timer? _hbTimer;
  void Function(Msg msg)? handler;
  final Completer<void> _closedCompleter = Completer<void>();

  int _receivedMsgs = 0;
  int _receivedBytes = 0;
  int _processedCount = 0;

  _PullSubscription(this._nc, this.stream, this.consumer, this.options)
      : _inbox = '_INBOX.${Nuid.nextGlobal()}';

  void start() {
    var s = _nc.subscribe(_inbox);
    _sub = s.listen(_onMessage);
    _pull();
  }

  void _resetHeartbeatTimer() {
    _hbTimer?.cancel();
    Duration? hb = options.idleHeartbeat;
    if (hb == null && options.expires > const Duration(seconds: 10)) {
      hb = const Duration(seconds: 5);
    }

    if (hb == null) return;

    var timeout = hb * 2;
    _hbTimer = Timer(timeout, () {
      if (isStopped) return;
      stop(); // Stop this subscription
      if (options.consumeErrorHandler != null) {
        options.consumeErrorHandler!(this, Exception("Heartbeat Timeout"));
      }
    });
  }

  void _onMessage(Msg msg) {
    if (isStopped) return;

    _resetHeartbeatTimer();

    if (msg.isIdleHeartbeat) {
      return;
    }
    if (msg.statusCode == 404 || msg.statusCode == 408) {
      _checkPending();
      return;
    }

    if (handler != null) {
      handler!(msg);
      _processedCount++;
      if (options.stopAfter > 0 && _processedCount >= options.stopAfter) {
        stop();
        return;
      }
    }

    _receivedMsgs++;
    _receivedBytes += msg.data.length;
    _checkPending();
  }

  void _checkPending() {
    bool needsPull = false;

    int thresholdMsgs = options.thresholdMessages;
    if (thresholdMsgs == 0) thresholdMsgs = options.maxMessages ~/ 2;

    if (options.maxMessages > 0 && _receivedMsgs >= thresholdMsgs) {
      needsPull = true;
    }

    if (options.maxBytes > 0) {
      int thresholdBytes = options.thresholdBytes;
      if (thresholdBytes == 0) thresholdBytes = options.maxBytes ~/ 2;
      if (_receivedBytes >= thresholdBytes) {
        needsPull = true;
      }
    }

    if (needsPull) {
      _pull();
    }
  }

  void _pull() {
    if (isStopped || _draining) return;

    var subject = '\$JS.API.CONSUMER.MSG.NEXT.$stream.$consumer';

    Duration? hb = options.idleHeartbeat;
    if (hb == null && options.expires > const Duration(seconds: 10)) {
      hb = const Duration(seconds: 5);
    }

    var payload = {
      'batch': options.maxMessages,
      if (options.maxBytes > 0) 'max_bytes': options.maxBytes,
      'no_wait': false,
      'expires': options.expires.inMicroseconds * 1000,
      if (hb != null) 'idle_heartbeat': hb.inMicroseconds * 1000,
    };

    _nc.publishString(subject, jsonEncode(payload), replyTo: _inbox);

    _receivedMsgs = 0;
    _receivedBytes = 0;

    _resetHeartbeatTimer();
  }

  @override
  void stop() {
    isStopped = true;
    _hbTimer?.cancel();
    _sub?.cancel();
    if (!_closedCompleter.isCompleted) _closedCompleter.complete();
  }

  @override
  Future<void> drain() async {
    // Stop pulling new messages but let in-flight messages arrive
    _draining = true;
    _hbTimer?.cancel();
    // Wait briefly for in-flight messages
    await Future.delayed(const Duration(milliseconds: 500));
    isStopped = true;
    await _sub?.cancel();
    if (!_closedCompleter.isCompleted) _closedCompleter.complete();
  }

  @override
  Future<void> get closed => _closedCompleter.future;
}
