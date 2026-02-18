import 'dart:async';
import 'dart:convert';
import 'dart:math';
import 'dart:typed_data';

import 'common.dart';
import 'constants.dart';
import 'parser.dart';
import 'types.dart';
import 'nuid.dart';
import 'nkeys.dart';
import 'transport.dart';
import 'validation.dart';
import 'platform.dart' as platform;

class Client implements ParserListener {
  ClientOptions _options;
  Transport? _transport;
  late Parser _parser;
  Status _status = Status.disconnected;
  final Completer<void> _connectCompleter = Completer<void>();

  // Server tracking
  List<_Server> _serverPool = [];
  _Server? _currentServer;
  Uri? _currentUri;
  Map<String, dynamic>? _serverInfo;
  int _maxPayload = -1;
  bool _headersSupported = true;
  int _proto = 0;

  // Pings
  Timer? _pingTimer;
  int _pingsOut = 0;

  // Subscriptions
  final Map<int, Subscription> _subs = {};
  int _sidCounter = 1;

  // Events
  final StreamController<Status> _statusController =
      StreamController<Status>.broadcast();
  Stream<Status> get statusStream => _statusController.stream;

  StreamSubscription? _transportSub;
  Completer<void>? _handshakeCompleter;
  Completer<void>? _connectPongCompleter;

  // Reconnect & Buffer
  final BytesBuilder _pendingBuffer = BytesBuilder();
  Timer? _reconnectTimer;
  bool _didDisconnectCallback = false;
  int _reconnectRounds = 0;
  final Set<String> _discoveredServers = {};
  Exception? _lastError;
  String? _respSubPrefix;
  Subscription? _respMux;
  final Map<String, _RequestState> _respMap = {};

  // Stats
  final ConnectionStats _stats = ConnectionStats();

  // Flush/RTT management
  final List<Completer<void>> _pongWaiters = [];

  Client({ClientOptions? options}) : _options = options ?? ClientOptions() {
    _parser = Parser(this);
    _setupServerPool();
  }

  Status get status => _status;
  ConnectionStats get stats => _stats;
  List<String> get servers => List.unmodifiable(_serverPool.map((s) => s.url));
  String? get connectedUrl => _transport != null && _status == Status.connected
      ? _currentServer?.url
      : null;
  Map<String, dynamic>? get serverInfo => _serverInfo;
  int get maxPayload => _maxPayload;
  bool get headersSupported => _headersSupported;
  List<String> get discoveredServers =>
      List.unmodifiable(_discoveredServers.toList());
  int get numSubscriptions => _subs.length;
  Exception? get lastError => _lastError;
  String? get clientIP => _serverInfo?['client_ip'];
  int? get clientID {
    var id = _serverInfo?['client_id'];
    if (id is int) return id;
    if (id is String) return int.tryParse(id);
    return null;
  }

  String? get connectedServerId => _serverInfo?['server_id'];
  String? get connectedServerName => _serverInfo?['server_name'];
  String? get connectedServerVersion => _serverInfo?['version'];
  String? get connectedClusterName {
    var cluster = _serverInfo?['cluster'];
    if (cluster is String) return cluster;
    if (cluster is Map) return cluster['name'];
    return null;
  }

  bool get isDraining =>
      _status == Status.drainingSubs || _status == Status.drainingPubs;

  void forceReconnect() {
    _processOpError(NatsError('nats: force reconnect'));
  }

  TlsConnectionState? get tlsConnectionState {
    if (_transport != null && _transport!.isSecure) {
      return TlsConnectionState(
          _transport!.peerCertificate, _transport!.selectedProtocol);
    }
    return null;
  }

  void setClosedHandler(ConnectionHandler cb) => _options.onClosed = cb;
  void setDisconnectedHandler(ConnectionErrorHandler cb) =>
      _options.onDisconnected = cb;
  void setReconnectedHandler(ConnectionHandler cb) =>
      _options.onReconnected = cb;
  void setErrorHandler(AsyncErrorHandler cb) => _options.onError = cb;

  void _setupServerPool() {
    var urls = _options.servers.isEmpty ? [defaultUrl] : _options.servers;
    var hasWs = false;
    var hasNonWs = false;
    _serverPool = urls.map((u) {
      var uri = Uri.parse(u);
      var scheme = uri.scheme.toLowerCase();
      var isWs = scheme == 'ws' || scheme == 'wss';
      if (isWs) {
        hasWs = true;
      } else {
        hasNonWs = true;
      }
      if (_options.wsPath != null && _options.wsPath!.isNotEmpty && isWs) {
        var path = _options.wsPath!;
        if (!path.startsWith('/')) {
          path = '/$path';
        }
        uri = uri.replace(path: path);
        u = uri.toString();
      }
      return _Server(u);
    }).toList();
    if (hasWs && hasNonWs) {
      throw NatsError(
          'mixing of websocket and non websocket URLs is not allowed');
    }
    if (!_options.noRandomize) {
      _serverPool.shuffle();
    }
    _currentServer = _serverPool.isNotEmpty ? _serverPool.first : null;
  }

  Future<void> connect() async {
    if (_status == Status.connected || _status == Status.connecting) {
      return;
    }

    _status = Status.connecting;
    _statusController.add(_status);

    // Initial connection attempt (fail fast if all servers down)
    Exception? lastError;
    for (int i = 0; i < _serverPool.length; i++) {
      _currentServer = _serverPool[i];
      try {
        await _connectToOne(_serverPool[i].url);
        _status = Status.connected;
        _statusController.add(_status);
        _didDisconnectCallback = false;
        _reconnectRounds = 0;
        _options.onConnected?.call();
        if (!_connectCompleter.isCompleted) {
          _connectCompleter.complete();
        }
        return;
      } catch (e) {
        if (e is Exception) {
          lastError = e;
        } else {
          lastError = Exception(e.toString());
        }
        _closeSocket();
      }
    }

    _status = Status.disconnected;
    _statusController.add(_status);
    if (_options.retryOnFailedConnect && _options.allowReconnect) {
      _scheduleReconnect(lastError ?? errNoServers);
      return;
    }
    throw lastError ?? errNoServers;
  }

  Future<void> _connectToOne(String urlString) async {
    Uri uri = Uri.parse(urlString);
    _currentUri = uri;

    try {
      if (_options.inProcessProvider != null) {
        _transport = await _options.inProcessProvider!();
      } else if (_options.transportFactory != null) {
        _transport = await _options.transportFactory!(uri, _options);
      } else if (uri.scheme == 'ws' || uri.scheme == 'wss') {
        if (_options.wsHeaders != null && _options.wsHeadersHandler != null) {
          throw errWebSocketHeadersAlreadySet;
        }
        var headers = _options.wsHeaders;
        if (_options.wsHeadersHandler != null) {
          headers = await _options.wsHeadersHandler!();
        }
        var ws = await platform.connectWebSocket(
          urlString,
          headers: headers,
          compression: _options.wsCompression,
        );
        _transport = WsTransport(ws, uri.scheme == 'wss');
      } else {
        if (platform.isWeb) {
          throw errWebSocketRequired;
        }
        // TCP
        dynamic socket;
        if (_options.secure ||
            _options.tlsHandshakeFirst ||
            uri.scheme == 'tls') {
          var context = await _buildSecurityContext();
          var badCertHandler = _resolveBadCertificateHandler();
          socket = await platform.connectSecureSocket(
            uri.host,
            uri.port,
            context: context ?? _options.securityContext,
            timeout: _options.timeout,
            onBadCertificate: badCertHandler,
          );
        } else {
          socket = await platform.connectSocket(
            uri.host,
            uri.port,
            timeout: _options.timeout,
          );
        }
        _transport = TcpTransport(socket);
      }
    } catch (e) {
      throw NatsError("Connection failed to $urlString: $e");
    }

    _transport!.setTcpNoDelay(true);

    _transportSub = _transport!.stream.listen(
      (data) {
        _stats.inBytes += data.length;
        try {
          _parser.parse(data);
        } catch (e) {
          print("Parser error: $e");
          _close();
        }
      },
      onDone: () {
        _processOpError(NatsError("Socket closed"));
      },
      onError: (e) {
        _processOpError(NatsError("Socket error: $e"));
      },
      cancelOnError: false,
    );

    // Wait for INFO and Handshake
    _handshakeCompleter = Completer<void>();
    await _handshakeCompleter!.future.timeout(_options.timeout, onTimeout: () {
      throw errNoInfoReceived;
    });

    _pingsOut = 0;
    _startPingTimer();
  }

  Future<void> _processTlsUpgradeIfNeeded(Map<String, dynamic> info) async {
    bool tlsRequired = info['tls_required'] == true;

    if (tlsRequired &&
        _transport is TcpTransport &&
        _transport != null &&
        !_transport!.isSecure) {
      _transportSub?.pause();
      try {
        var context = await _buildSecurityContext();
        var badCertHandler = _resolveBadCertificateHandler();
        _transport = await _transport!.upgradeToTls(
            context: context ?? _options.securityContext,
            onBadCertificate: badCertHandler);

        _transportSub?.cancel();
        _transportSub = _transport!.stream.listen(
          (data) {
            _stats.inBytes += data.length;
            try {
              _parser.parse(data);
            } catch (e) {
              print("Parser error: $e");
              _close();
            }
          },
          onDone: () {
            _processOpError(NatsError("Socket closed"));
          },
          onError: (e) {
            _processOpError(NatsError("Socket error: $e"));
          },
        );
      } catch (e) {
        throw NatsError("TLS Upgrade failed: $e");
      }
    }
  }

  Future<platform.SecurityContext?> _buildSecurityContext() async {
    platform.SecurityContext? context = _options.securityContext;
    if (_options.securityContextProvider != null) {
      if (context != null) {
        throw errMultipleTlsConfigs;
      }
      context = await _options.securityContextProvider!();
    }
    if (_options.tlsCertHandler != null || _options.rootCAsHandler != null) {
      context ??= platform.SecurityContext();
      if (_options.tlsCertHandler != null) {
        await _options.tlsCertHandler!(context);
      }
      if (_options.rootCAsHandler != null) {
        await _options.rootCAsHandler!(context);
      }
    }
    if (_options.clientCertFile != null) {
      context ??= platform.SecurityContext();
      context.useCertificateChain(_options.clientCertFile!);
      if (_options.clientKeyFile != null) {
        context.usePrivateKey(_options.clientKeyFile!);
      }
    }
    return context;
  }

  bool Function(platform.X509Certificate cert)?
      _resolveBadCertificateHandler() {
    if (_options.badCertificateHandler != null) {
      return _options.badCertificateHandler;
    }
    if (_options.tlsSkipVerify != null) {
      return _options.tlsSkipVerify! ? (cert) => true : null;
    }
    final hasCustomContext = _options.securityContext != null ||
        _options.securityContextProvider != null ||
        _options.rootCAsHandler != null ||
        _options.tlsCertHandler != null;
    if (_options.secure && !hasCustomContext) {
      return (cert) => true;
    }
    return null;
  }

  Future<void> _sendConnect() async {
    if (_options.noEcho && _proto < 1) {
      throw errNoEchoNotSupported;
    }
    var user = _options.user;
    var pass = _options.password;
    var token = _options.token;

    var userInfo = _currentUri?.userInfo ?? '';
    if (userInfo.isNotEmpty) {
      var parts = userInfo.split(':');
      if (parts.length > 1) {
        user = Uri.decodeComponent(parts.first);
        pass = Uri.decodeComponent(parts.sublist(1).join(':'));
        token = null;
      } else {
        token = Uri.decodeComponent(parts.first);
        user = null;
        pass = null;
      }
    }

    if (_options.userInfoHandler != null) {
      if ((user != null && user.isNotEmpty) ||
          (pass != null && pass.isNotEmpty)) {
        throw errUserInfoAlreadySet;
      }
      var info = _options.userInfoHandler!();
      user = info.user;
      pass = info.pass;
    }

    if (_options.tokenHandler != null) {
      if (token != null && token.isNotEmpty) {
        throw errTokenAlreadySet;
      }
      token = _options.tokenHandler!();
    }

    var jwt = _options.userJwt;
    if (_options.userJwtHandler != null) {
      jwt = await _options.userJwtHandler!();
    }

    var nkey = _options.nkey;
    if (jwt != null && nkey != null) {
      throw errNkeyAndUser;
    }

    var connectPayload = {
      'verbose': _options.verbose,
      'pedantic': _options.pedantic,
      'user': user,
      'pass': pass,
      'auth_token': token,
      'tls_required': _options.secure,
      'name': _options.name,
      'lang': lang,
      'version': version,
      'protocol': 1,
      'echo': !_options.noEcho,
      'headers': _headersSupported,
      'no_responders': _headersSupported,
    };

    String? _credsContent;
    if (_options.userCredentialBytes != null) {
      _credsContent = utf8.decode(_options.userCredentialBytes!);
    } else if (_options.userCredentialsFile != null) {
      _credsContent =
          platform.readFileAsStringSync(_options.userCredentialsFile!);
    }

    if (_credsContent != null) {
      try {
        final creds = _credsContent;
        final jwt = NKeys.parseDecoratedJWT(creds);
        final nkeySeed = NKeys.parseDecoratedNKey(creds);

        if (jwt != null) {
          connectPayload['jwt'] = jwt;
        }

        if (nkeySeed != null && _nonce != null) {
          var sig = await NKeys.sign(nkeySeed, _nonce!);
          connectPayload['sig'] = sig;
          connectPayload['nkey'] = await NKeys.publicKey(nkeySeed);
        }
      } catch (e) {
        print("User Credentials processing failed: $e");
        _close();
        throw NatsError("User Credentials processing failed: $e");
      }
    } else {
      if (jwt != null) {
        connectPayload['jwt'] = jwt;
      }
      if (jwt != null || nkey != null) {
        if (_nonce == null) {
          throw errNoInfoReceived;
        }
        if (_options.signatureHandler != null) {
          var sigBytes = await _options
              .signatureHandler!(Uint8List.fromList(utf8.encode(_nonce!)));
          var sig = base64Url.encode(sigBytes).replaceAll('=', '');
          connectPayload['sig'] = sig;
          if (nkey != null) {
            connectPayload['nkey'] = nkey;
          }
        } else if (jwt != null && _options.userSeed != null) {
          try {
            var sig = await NKeys.sign(_options.userSeed!, _nonce!);
            connectPayload['sig'] = sig;
          } catch (e) {
            print("In-memory Credentials processing failed: $e");
            _close();
            throw NatsError("In-memory Credentials processing failed: $e");
          }
        } else if (nkey != null) {
          if (nkey.startsWith('S')) {
            try {
              var sig = await NKeys.sign(nkey, _nonce!);
              connectPayload['nkey'] = await NKeys.publicKey(nkey);
              connectPayload['sig'] = sig;
            } catch (e) {
              print("NKeys signing failed: $e");
              _close();
              throw NatsError("NKeys signing failed: $e");
            }
          } else {
            throw errNkeyButNoSigCb;
          }
        } else if (jwt != null) {
          throw errUserButNoSigCb;
        }
      }
    }

    _sendCommand('CONNECT ${jsonEncode(connectPayload)}', force: true);
    _nonce = null; // Clear nonce after use
  }

  void _sendCommand(String cmd, {bool force = false}) {
    List<int> bytes = utf8.encode('$cmd$crlf');
    if (_status == Status.connected || force) {
      if (_transport != null) {
        _transport!.add(bytes);
        _stats.outBytes += bytes.length;
      }
    } else {
      _bufferData(bytes);
    }
  }

  void _checkMaxPayload(int size) {
    if (_maxPayload > 0 && _status != Status.connecting) {
      if (size > _maxPayload) {
        throw errMaxPayload;
      }
    }
  }

  void _bufferData(List<int> data) {
    if (_pendingBuffer.length + data.length > _options.reconnectBufSize) {
      throw errReconnectBufExceeded;
    }
    _pendingBuffer.add(data);
  }

  void _startPingTimer() {
    _pingTimer?.cancel();
    if (_options.pingInterval <= Duration.zero) {
      return;
    }
    _pingTimer = Timer.periodic(_options.pingInterval, (timer) {
      if (_status != Status.connected) return;

      if (_pingsOut >= _options.maxPingsOut) {
        _processOpError(errStaleConnection);
        return;
      }

      _pingsOut++;
      _sendCommand('PING');
    });
  }

  Future<void> flush({Duration? timeout}) async {
    if (_status == Status.closed) throw errConnectionClosed;
    if (_status == Status.reconnecting ||
        _status == Status.disconnected ||
        _status == Status.connecting) {
      throw errConnectionReconnecting;
    }
    if (timeout != null && timeout <= Duration.zero) {
      throw errBadTimeout;
    }

    var completer = Completer<void>();
    _pongWaiters.add(completer);
    _sendCommand('PING', force: true);

    var waitTimeout = timeout ?? _options.timeout;
    return completer.future.timeout(waitTimeout, onTimeout: () {
      _pongWaiters.remove(completer);
      throw errTimeout;
    });
  }

  Future<Duration> rtt() async {
    if (_status == Status.closed) throw errConnectionClosed;

    var start = DateTime.now();
    await flush(timeout: _options.timeout);
    return DateTime.now().difference(start);
  }

  Future<void> drain() async {
    if (_status == Status.closed) return;

    _status = Status.drainingSubs;
    _statusController.add(_status);

    try {
      await flush(timeout: _options.drainTimeout);
    } catch (_) {
      // Ignore flush error on drain
    }
    await Future.delayed(const Duration(milliseconds: 100));

    // Close all subscriptions gracefully
    // Note: StreamController.close() allows streams to be drained by listeners.
    var subsToClose = List<Subscription>.from(_subs.values);
    for (var s in subsToClose) {
      await s._drain(timeout: _options.drainTimeout);
    }
    _subs.clear();

    _status = Status.drainingPubs;
    _statusController.add(_status);

    try {
      await flush(timeout: _options.drainTimeout);
    } catch (e) {
      // Ignore flush error on drain
    }

    _close();
  }

  void publish(String subject, Uint8List data,
      {String? replyTo, Map<String, List<String>>? headers}) {
    final reply = (replyTo != null && replyTo.isNotEmpty) ? replyTo : null;
    if (!_options.skipSubjectValidation) {
      validateSubject(subject);
      if (reply != null) {
        validateSubject(reply);
      }
    } else if (subject.isEmpty) {
      throw errBadSubject;
    }
    if (_status == Status.closed) {
      throw errConnectionClosed;
    }
    if (_status == Status.drainingPubs || _status == Status.drainingSubs) {
      throw errConnectionDraining;
    }

    _stats.outMsgs++;

    if (headers == null || headers.isEmpty) {
      String head;
      if (reply != null) {
        head = 'PUB $subject $reply ${data.length}';
      } else {
        head = 'PUB $subject ${data.length}';
      }

      _checkMaxPayload(data.length);

      var bb = BytesBuilder();
      bb.add(utf8.encode('$head$crlf'));
      bb.add(data);
      bb.add(utf8.encode(crlf));

      var bytes = bb.toBytes();

      if (_status == Status.connected) {
        if (_transport != null) {
          _transport!.add(bytes);
          _stats.outBytes += bytes.length;
        }
      } else {
        _bufferData(bytes);
      }
    } else {
      if (!_headersSupported) {
        throw errHeadersNotSupported;
      }
      var headerBytes = _serializeHeaders(headers);
      int hlen = headerBytes.length;
      int tlen = hlen + data.length;

      String head;
      if (reply != null) {
        head = 'HPUB $subject $reply $hlen $tlen';
      } else {
        head = 'HPUB $subject $hlen $tlen';
      }

      _checkMaxPayload(tlen);

      var bb = BytesBuilder();
      bb.add(utf8.encode('$head$crlf'));
      bb.add(headerBytes);
      bb.add(data);
      bb.add(utf8.encode(crlf));

      var bytes = bb.toBytes();

      if (_status == Status.connected) {
        if (_transport != null) {
          _transport!.add(bytes);
          _stats.outBytes += bytes.length;
        }
      } else {
        _bufferData(bytes);
      }
    }
  }

  Uint8List _serializeHeaders(Map<String, List<String>> headers) {
    var bb = BytesBuilder();
    bb.add(utf8.encode('NATS/1.0$crlf'));
    headers.forEach((k, v) {
      for (var val in v) {
        bb.add(utf8.encode('$k: $val$crlf'));
      }
    });
    bb.add(utf8.encode(crlf));
    return bb.toBytes();
  }

  void publishString(String subject, String str,
      {String? replyTo, Map<String, List<String>>? headers}) {
    publish(subject, Uint8List.fromList(utf8.encode(str)),
        replyTo: replyTo, headers: headers);
  }

  void publishMsg(Msg msg) {
    publish(msg.subject, msg.data, replyTo: msg.reply, headers: msg.headers);
  }

  void publishRequest(String subject, String reply, Uint8List data,
      {Map<String, List<String>>? headers}) {
    publish(subject, data, replyTo: reply, headers: headers);
  }

  Subscription subscribe(String subject,
      {String? queueGroup, int? maxMessages}) {
    if (!_options.skipSubjectValidation && badSubject(subject)) {
      throw errBadSubject;
    } else if (_options.skipSubjectValidation && subject.isEmpty) {
      throw errBadSubject;
    }
    if (queueGroup != null && queueGroup.isNotEmpty && badQueue(queueGroup)) {
      throw errBadQueueName;
    }
    if (_status == Status.closed) {
      throw errConnectionClosed;
    }
    if (_status == Status.drainingPubs || _status == Status.drainingSubs) {
      throw errConnectionDraining;
    }

    int sid = _sidCounter++;
    var sub = Subscription(
      sid: sid,
      subject: subject,
      queueGroup: queueGroup,
      sendUnsub: _sendUnsub,
      removeSub: _removeSub,
      onError: _options.onError,
      permissionErrOnSubscribe: _options.permissionErrOnSubscribe,
    );
    _subs[sid] = sub;

    if (_status != Status.reconnecting) {
      if (queueGroup != null && queueGroup.isNotEmpty) {
        _sendCommand('SUB $subject $queueGroup $sid');
      } else {
        _sendCommand('SUB $subject $sid');
      }
    }

    if (maxMessages != null) {
      sub.autoUnsubscribe(maxMessages);
    }

    return sub;
  }

  Subscription queueSubscribe(String subject, String queueGroup,
      {int? maxMessages}) {
    return subscribe(subject, queueGroup: queueGroup, maxMessages: maxMessages);
  }

  String newInbox() {
    var prefix = _options.inboxPrefix;
    if (prefix.isEmpty) {
      prefix = defaultInboxPrefix;
    }
    if (prefix.endsWith('.')) {
      prefix = prefix.substring(0, prefix.length - 1);
    }
    return '$prefix.${Nuid.nextGlobal()}';
  }

  void _sendUnsub(int sid, {int? maxMessages}) {
    if (_status == Status.reconnecting) {
      return;
    }
    if (maxMessages != null) {
      _sendCommand('UNSUB $sid $maxMessages');
    } else {
      _sendCommand('UNSUB $sid');
    }
  }

  void _removeSub(int sid) {
    _subs.remove(sid);
  }

  Future<Msg> request(String subject, Uint8List data,
      {Duration? timeout, Map<String, List<String>>? headers}) {
    if (!_options.skipSubjectValidation) {
      validateSubject(subject);
    } else if (subject.isEmpty) {
      throw errBadSubject;
    }
    if (timeout != null && timeout <= Duration.zero) {
      throw errBadTimeout;
    }
    if (_options.useOldRequestStyle) {
      return _requestOld(subject, data, timeout: timeout, headers: headers);
    }
    return _requestNew(subject, data, timeout: timeout, headers: headers);
  }

  Future<Msg> _requestOld(String subject, Uint8List data,
      {Duration? timeout, Map<String, List<String>>? headers}) {
    String inbox = newInbox();
    var completer = Completer<Msg>();

    var sub = subscribe(inbox, maxMessages: 1);

    StreamSubscription? subListen;
    subListen = sub.listen((msg) {
      if (msg.isNoResponders) {
        completer.completeError(errNoResponders);
      } else {
        completer.complete(msg);
      }
      subListen?.cancel();
      sub.unsubscribe();
    });

    publish(subject, data, replyTo: inbox, headers: headers);

    return completer.future.timeout(timeout ?? _options.timeout, onTimeout: () {
      subListen?.cancel();
      sub.unsubscribe();
      throw errTimeout;
    });
  }

  Future<Msg> _requestNew(String subject, Uint8List data,
      {Duration? timeout, Map<String, List<String>>? headers}) {
    final waitTimeout = timeout ?? _options.timeout;
    if (waitTimeout <= Duration.zero) {
      throw errBadTimeout;
    }
    final inbox = _newRespInbox();
    final completer = Completer<Msg>();
    Timer? timer;
    timer = Timer(waitTimeout, () {
      final state = _respMap.remove(inbox);
      if (state != null && !completer.isCompleted) {
        completer.completeError(errTimeout);
      }
    });
    _respMap[inbox] = _RequestState(completer, timer);

    try {
      publish(subject, data, replyTo: inbox, headers: headers);
    } catch (e) {
      final state = _respMap.remove(inbox);
      state?.timer?.cancel();
      rethrow;
    }

    return completer.future;
  }

  Future<Msg> requestString(String subject, String data,
      {Duration? timeout, Map<String, List<String>>? headers}) {
    return request(subject, Uint8List.fromList(utf8.encode(data)),
        timeout: timeout, headers: headers);
  }

  Future<Msg> requestMsg(Msg msg, {Duration? timeout}) {
    return request(msg.subject, msg.data,
        timeout: timeout, headers: msg.headers);
  }

  void _ensureRespSubscription() {
    if (_respMux != null) return;
    _respSubPrefix = '${newInbox()}.';
    final subject = '${_respSubPrefix!}*';
    final sub = subscribe(subject);
    _respMux = sub;
    sub.listen(_processResponseMsg);
  }

  String _newRespInbox() {
    _ensureRespSubscription();
    return '${_respSubPrefix!}${Nuid.nextGlobal()}';
  }

  void _processResponseMsg(Msg msg) {
    final state = _respMap.remove(msg.subject);
    if (state == null) {
      return;
    }
    state.timer?.cancel();
    if (msg.isNoResponders) {
      if (!state.completer.isCompleted) {
        state.completer.completeError(errNoResponders);
      }
      return;
    }
    if (!state.completer.isCompleted) {
      state.completer.complete(msg);
    }
  }

  void close() {
    _close(userInitiated: true);
  }

  void _close({bool userInitiated = false}) {
    if (_status == Status.closed) return;
    if (!_didDisconnectCallback &&
        !(userInitiated && _options.noCallbacksAfterClientClose)) {
      _didDisconnectCallback = true;
      _options.onDisconnected?.call(null);
    }
    _status = Status.closed;
    _statusController.add(_status);
    _closeSocket();
    _pingTimer?.cancel();
    _reconnectTimer?.cancel();
    _pendingBuffer.clear();
    _clearPendingRequests(errConnectionClosed);

    _clearPendingPongs(errConnectionClosed);

    // Close all subs
    final subs = List<Subscription>.from(_subs.values);
    for (var s in subs) {
      s._close();
    }
    _subs.clear();

    if (!(userInitiated && _options.noCallbacksAfterClientClose)) {
      _options.onClosed?.call();
    }
  }

  void _closeSocket() {
    _transportSub?.cancel();
    _transportSub = null;
    _transport?.close();
    _transport = null;
  }

  void _processOpError(Exception e) {
    print("Op Error: $e");
    if (_status == Status.closed) return;

    _lastError = e;
    _options.onError?.call(e);

    if (_handshakeCompleter != null && !_handshakeCompleter!.isCompleted) {
      _failConnect(e);
      _closeSocket();
      return;
    }

    if (_options.allowReconnect && _options.maxReconnect != 0) {
      _scheduleReconnect(e);
    } else {
      if (!_didDisconnectCallback) {
        _didDisconnectCallback = true;
        _options.onDisconnected?.call(e);
      }
      _close();
    }
  }

  void _scheduleReconnect(Exception e) {
    if (_status == Status.reconnecting) return;

    _status = Status.reconnecting;
    _statusController.add(_status);
    if (!_didDisconnectCallback) {
      _didDisconnectCallback = true;
      _options.onDisconnected?.call(e);
    }
    _closeSocket();
    _clearPendingPongs(errConnectionClosed);
    _clearPendingRequests(errConnectionClosed);

    _reconnectLoop();
  }

  void _reconnectLoop() async {
    while (_status == Status.reconnecting) {
      if (_serverPool.isEmpty) {
        _close();
        return;
      }
      for (int i = 0; i < _serverPool.length; i++) {
        var server = _selectNextServer();
        if (server == null) {
          _close();
          return;
        }
        try {
          await _connectToOne(server.url);
          _status = Status.connected;
          _statusController.add(_status);
          _stats.reconnects++;
          _didDisconnectCallback = false;
          _reconnectRounds = 0;
          server.reconnects = 0;
          _options.onReconnected?.call();
          _resendSubscriptions();
          _flushPending();
          return;
        } catch (e) {
          server.reconnects++;
          if (e is Exception) {
            _options.onReconnectError?.call(e);
          } else {
            _options.onReconnectError?.call(Exception(e.toString()));
          }
        }
      }

      var duration = _options.reconnectWait;
      var scheme = _currentUri?.scheme ?? '';
      var useTls = _options.secure || scheme == 'tls' || scheme == 'wss';
      var jitter =
          useTls ? _options.reconnectJitterTLS : _options.reconnectJitter;
      if (_options.reconnectDelayHandler != null) {
        _reconnectRounds++;
        duration = _options.reconnectDelayHandler!(_reconnectRounds);
      } else {
        if (jitter > Duration.zero) {
          var ms = jitter.inMilliseconds;
          var r = Random().nextInt(ms);
          duration += Duration(milliseconds: r);
        }
      }

      await Future.delayed(duration);
    }
  }

  _Server? _selectNextServer() {
    if (_currentServer == null) {
      if (_serverPool.isEmpty) return null;
      _currentServer = _serverPool.first;
      return _currentServer;
    }
    var idx = _serverPool.indexOf(_currentServer!);
    if (idx < 0) {
      if (_serverPool.isEmpty) return null;
      _currentServer = _serverPool.first;
      return _currentServer;
    }
    var s = _currentServer!;
    _serverPool.removeAt(idx);
    var maxReconnect = _options.maxReconnect;
    if (maxReconnect < 0 || s.reconnects < maxReconnect) {
      _serverPool.add(s);
    }
    if (_serverPool.isEmpty) {
      _currentServer = null;
      return null;
    }
    _currentServer = _serverPool.first;
    return _currentServer;
  }

  void _flushPending() {
    if (_pendingBuffer.isNotEmpty) {
      if (_transport != null) {
        _transport!.add(_pendingBuffer.toBytes());
        _stats.outBytes += _pendingBuffer.length;
      }
      _pendingBuffer.clear();
    }
  }

  void _clearPendingRequests(Exception err) {
    if (_respMap.isEmpty) return;
    for (final entry in _respMap.entries) {
      entry.value.timer?.cancel();
      if (!entry.value.completer.isCompleted) {
        entry.value.completer.completeError(err);
      }
    }
    _respMap.clear();
  }

  void _clearPendingPongs(Exception err) {
    if (_pongWaiters.isEmpty) return;
    for (var w in _pongWaiters) {
      if (!w.isCompleted) {
        w.completeError(err);
      }
    }
    _pongWaiters.clear();
  }

  void _failConnect(Exception err) {
    if (_connectPongCompleter != null) {
      _pongWaiters.remove(_connectPongCompleter);
      if (!_connectPongCompleter!.isCompleted) {
        _connectPongCompleter!.completeError(err);
      }
      _connectPongCompleter = null;
    }
    if (_handshakeCompleter != null && !_handshakeCompleter!.isCompleted) {
      _handshakeCompleter!.completeError(err);
      _handshakeCompleter = null;
    }
  }

  void _resendSubscriptions() {
    for (var sub in _subs.values) {
      sub._clearPermissionErr();
      if (sub.queueGroup != null && sub.queueGroup!.isNotEmpty) {
        _sendCommand('SUB ${sub.subject} ${sub.queueGroup} ${sub.sid}');
      } else {
        _sendCommand('SUB ${sub.subject} ${sub.sid}');
      }

      if (sub.maxMsgs != null) {
        var remaining = sub.maxMsgs! - sub.delivered;
        if (remaining <= 0) {
          sub.unsubscribe();
        } else {
          _sendUnsub(sub.sid, maxMessages: remaining);
        }
      }
    }
  }

  // ParserListener implementation

  @override
  void onMessage(MsgArg arg, Uint8List data) {
    _stats.inMsgs++;
    var sub = _subs[arg.sid];
    if (sub != null) {
      String subject = utf8.decode(arg.subject!);
      String? reply;
      if (arg.reply != null) {
        reply = utf8.decode(arg.reply!);
      }

      Uint8List payload = data;
      Map<String, List<String>>? headers;

      if (arg.hdr >= 0 && arg.hdr <= data.length) {
        int hlen = arg.hdr;
        var headerBytes = data.sublist(0, hlen);
        payload = data.sublist(hlen);

        headers = _parseHeaders(headerBytes);
      }

      var msg = Msg(
        subject: subject,
        reply: reply,
        data: payload,
        headers: headers,
        client: this,
      );
      sub._handleMsg(msg);
    }
  }

  Map<String, List<String>> _parseHeaders(Uint8List headerBytes) {
    // Format: NATS/1.0\r\nKey: Value\r\n\r\n
    var headers = <String, List<String>>{};
    String s = utf8.decode(headerBytes);
    var lines = s.split('\r\n');

    // First line is status line or version.
    if (lines.isNotEmpty) {
      var statusLine = lines[0].trim();
      // Check for status "NATS/1.0 100 Idle Heartbeat"
      if (statusLine.startsWith('NATS/1.0')) {
        var parts = statusLine.split(' ');
        if (parts.length > 1) {
          headers['Status'] = [parts[1]];
          if (parts.length > 2) {
            headers['Description'] = [parts.sublist(2).join(' ')];
          }
        }
      }
    }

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

  @override
  void onOK() {
    // No-op for now unless we track acks
  }

  @override
  void onError(String error) {
    print("NATS Server Error: $error");
    var normalized = _normalizeServerError(error);
    var lower = normalized.toLowerCase();

    if (lower.contains('stale connection')) {
      _processOpError(errStaleConnection);
      return;
    }
    if (lower.contains('maximum connections exceeded')) {
      _processOpError(errMaxConnectionsExceeded);
      return;
    }
    if (lower.contains('maximum account active connections exceeded')) {
      _processOpError(errMaxAccountConnectionsExceeded);
      return;
    }
    if (lower.startsWith('permissions violation')) {
      _processPermissionError(normalized);
      return;
    }
    if (lower.startsWith('maximum subscriptions exceeded')) {
      _processTransientError(errMaxSubscriptionsExceeded);
      return;
    }
    if (lower.startsWith('authorization violation')) {
      _processAuthError(errAuthorization);
      return;
    }
    if (lower.startsWith('user authentication expired')) {
      _processAuthError(errAuthExpired);
      return;
    }
    if (lower.startsWith('user authentication revoked')) {
      _processAuthError(errAuthRevoked);
      return;
    }
    if (lower.startsWith('account authentication expired')) {
      _processAuthError(errAccountAuthExpired);
      return;
    }

    _processOpError(NatsError('nats: $normalized'));
  }

  static final RegExp _permissionsRe =
      RegExp(r'Subscription to "(\S+)"', caseSensitive: false);
  static final RegExp _permissionsQueueRe =
      RegExp(r'using queue "(\S+)"', caseSensitive: false);

  void _processTransientError(Exception err) {
    _lastError = err;
    _options.onError?.call(err);
  }

  void _processPermissionError(String normalized) {
    final err = NatsError('nats: $normalized');
    _lastError = err;

    final match = _permissionsRe.firstMatch(normalized);
    if (match != null && match.groupCount >= 1) {
      final subject = match.group(1)!;
      final queueMatch = _permissionsQueueRe.firstMatch(normalized);
      final queue = queueMatch != null && queueMatch.groupCount >= 1
          ? queueMatch.group(1)!
          : '';
      for (final sub in _subs.values) {
        final subQueue = sub.queueGroup ?? '';
        if (sub.subject == subject && subQueue == queue) {
          sub._setPermissionErr(err, notify: _options.permissionErrOnSubscribe);
        }
      }
    }

    _options.onError?.call(err);
  }

  void _processAuthError(Exception err) {
    final server = _currentServer;
    if (server != null) {
      final lastErr = server.lastAuthError?.toString();
      if (lastErr == err.toString() && !_options.ignoreAuthErrorAbort) {
        _lastError = err;
        _options.onError?.call(err);
        if (!_didDisconnectCallback) {
          _didDisconnectCallback = true;
          _options.onDisconnected?.call(err);
        }
        _failConnect(err);
        _close();
        return;
      }
      server.lastAuthError = err;
    }
    if (_handshakeCompleter != null && !_handshakeCompleter!.isCompleted) {
      _failConnect(err);
      _closeSocket();
      return;
    }
    _processOpError(err);
  }

  @override
  void onPing() {
    _sendCommand('PONG');
  }

  @override
  void onPong() {
    if (_pingsOut > 0) {
      _pingsOut--;
    }
    // Process flush waiters
    if (_pongWaiters.isNotEmpty) {
      var waiter = _pongWaiters.removeAt(0);
      if (!waiter.isCompleted) {
        waiter.complete();
      }
    }
  }

  @override
  void onInfo(Map<String, dynamic> info) {
    _serverInfo = info;
    _maxPayload =
        (info['max_payload'] is int) ? info['max_payload'] as int : -1;
    _headersSupported = info['headers'] == true;
    _proto = (info['proto'] is int) ? info['proto'] as int : 0;

    if (info['ldm'] == true) {
      _status = Status.lameDuckMode;
      _statusController.add(_status);
      _options.onLameDuckMode?.call();
    }

    // Handle Handshake
    if (_handshakeCompleter != null && !_handshakeCompleter!.isCompleted) {
      _processTlsUpgradeIfNeeded(info).then((_) async {
        await _sendConnect();
        _connectPongCompleter = Completer<void>();
        _pongWaiters.add(_connectPongCompleter!);
        _sendCommand('PING', force: true);
        await _connectPongCompleter!.future.timeout(_options.timeout,
            onTimeout: () {
          throw errTimeout;
        });
        _connectPongCompleter = null;
        if (_handshakeCompleter != null && !_handshakeCompleter!.isCompleted) {
          _handshakeCompleter!.complete();
          _handshakeCompleter = null;
        }
      }).catchError((e) {
        if (_handshakeCompleter != null && !_handshakeCompleter!.isCompleted) {
          _handshakeCompleter!.completeError(e);
          _handshakeCompleter = null;
        }
      });
    }

    // Check connect_urls
    if (info.containsKey('connect_urls')) {
      List<dynamic> urls = info['connect_urls'];
      bool added = false;
      for (var u in urls) {
        // Assume format "host:port"
        // We need to know the scheme. We assume same as current or "nats://"
        // But _servers might contain "tls://".
        // We'll construct a URL.

        // Simple logic: if not present, add.
        // But we store full URLs.
        // If current connection is secure, maybe use tls://?
        // Go client: "implicit servers... scheme is inherited from the current connection"

        String scheme = 'nats';
        if ((_transport != null && _transport!.isSecure) || _options.secure) {
          // Basic check
          scheme = 'tls';
        }

        // If u contains scheme, use it.
        String urlStr;
        if (u.contains('://')) {
          urlStr = u;
        } else {
          urlStr = '$scheme://$u';
        }

        var implicitUri = Uri.parse(urlStr);
        if ((implicitUri.userInfo.isEmpty) &&
            _currentUri != null &&
            _currentUri!.userInfo.isNotEmpty) {
          implicitUri = implicitUri.replace(userInfo: _currentUri!.userInfo);
          urlStr = implicitUri.toString();
        }

        if (_options.wsPath != null &&
            _options.wsPath!.isNotEmpty &&
            (implicitUri.scheme == 'ws' || implicitUri.scheme == 'wss') &&
            (implicitUri.path.isEmpty || implicitUri.path == '/')) {
          var path = _options.wsPath!;
          if (!path.startsWith('/')) {
            path = '/$path';
          }
          implicitUri = implicitUri.replace(path: path);
          urlStr = implicitUri.toString();
        }

        if (_isMixedWebsocket(urlStr)) {
          continue;
        }

        var exists = _serverPool.any((s) => s.url == urlStr);
        if (!exists) {
          _serverPool.add(_Server(urlStr));
          _discoveredServers.add(urlStr);
          added = true;
        }
      }
      if (added) {
        _options.onDiscoveredServers?.call();
      }
    }

    if (info.containsKey('nonce')) {
      _nonce = info['nonce'];
    }
  }

  bool _isMixedWebsocket(String url) {
    var isWs = _isWebsocketUrl(url);
    var hasWs = _serverPool.any((s) => _isWebsocketUrl(s.url));
    var hasNonWs = _serverPool.any((s) => !_isWebsocketUrl(s.url));
    if ((isWs && hasNonWs) || (!isWs && hasWs)) {
      return true;
    }
    return false;
  }

  bool _isWebsocketUrl(String url) {
    var scheme = Uri.parse(url).scheme.toLowerCase();
    return scheme == 'ws' || scheme == 'wss';
  }

  String? _nonce;

  String _normalizeServerError(String error) {
    var normalized = error.trim();
    if (normalized.toLowerCase().startsWith('-err')) {
      normalized = normalized.substring(4).trim();
    }
    if ((normalized.startsWith("'") && normalized.endsWith("'")) ||
        (normalized.startsWith('"') && normalized.endsWith('"'))) {
      normalized = normalized.substring(1, normalized.length - 1);
    }
    return normalized;
  }
}

class _RequestState {
  final Completer<Msg> completer;
  final Timer? timer;

  _RequestState(this.completer, this.timer);
}

class _Server {
  final String url;
  int reconnects = 0;
  Exception? lastAuthError;

  _Server(this.url);
}

class Subscription extends Stream<Msg> {
  final int sid;
  final String subject;
  final String? queueGroup;
  final StreamController<Msg> _controller;
  final void Function(int sid, {int? maxMessages}) _sendUnsub;
  final void Function(int sid) _removeSub;
  final AsyncErrorHandler? _onError;
  final bool _permissionErrOnSubscribe;
  int _delivered = 0;
  int? _maxMsgs;
  bool _closed = false;
  bool _isAsync = false;
  bool _isSync = false;
  int _pendingMsgs = 0;
  int _pendingBytes = 0;
  int _pendingMsgsLimit = defaultSubPendingMsgsLimit;
  int _pendingBytesLimit = defaultSubPendingBytesLimit;
  int _dropped = 0;
  int _maxPendingMsgs = 0;
  int _maxPendingBytes = 0;
  Exception? _permissionsErr;
  bool _draining = false;
  Completer<void>? _drainCompleter;
  Timer? _drainGraceTimer;
  bool _drainGraceActive = false;
  SubStatus _subStatus = SubStatus.active;
  final StreamController<SubStatus> _statusController =
      StreamController<SubStatus>.broadcast();

  Subscription({
    required this.sid,
    required this.subject,
    required this.queueGroup,
    required void Function(int sid, {int? maxMessages}) sendUnsub,
    required void Function(int sid) removeSub,
    AsyncErrorHandler? onError,
    bool permissionErrOnSubscribe = false,
  })  : _controller = StreamController<Msg>(sync: false),
        _sendUnsub = sendUnsub,
        _removeSub = removeSub,
        _onError = onError,
        _permissionErrOnSubscribe = permissionErrOnSubscribe {
    _controller.onCancel = () async {
      await unsubscribe();
    };
  }

  int get delivered => _delivered;
  int? get maxMsgs => _maxMsgs;
  bool get isValid => !_closed;
  int get pendingMessages => _pendingMsgs;
  int get pendingBytes => _pendingBytes;
  int get dropped => _dropped;
  SubStatus get subStatus => _subStatus;
  Stream<SubStatus> get statusChanged => _statusController.stream;

  @override
  bool get isBroadcast => _controller.stream.isBroadcast;

  @override
  StreamSubscription<Msg> listen(void Function(Msg event)? onData,
      {Function? onError, void Function()? onDone, bool? cancelOnError}) {
    if (_isSync) {
      throw errTypeSubscription;
    }
    _isAsync = true;
    return _controller.stream.listen((msg) {
      _decrementPending(msg);
      if (onData != null) {
        onData(msg);
      }
    }, onError: onError, onDone: onDone, cancelOnError: cancelOnError);
  }

  Future<Msg> nextMsg({Duration? timeout}) {
    if (_isAsync) {
      throw errSyncSubRequired;
    }
    if (_permissionErrOnSubscribe && _permissionsErr != null) {
      return Future.error(_permissionsErr!);
    }
    _isSync = true;
    var completer = Completer<Msg>();
    StreamSubscription? sub;
    sub = _controller.stream.listen((msg) {
      _decrementPending(msg);
      completer.complete(msg);
      sub?.cancel();
    }, onError: (e) {
      if (!completer.isCompleted) {
        completer.completeError(e);
      }
      sub?.cancel();
    });
    if (timeout != null) {
      if (timeout <= Duration.zero) {
        throw errBadTimeout;
      }
      return completer.future.timeout(timeout, onTimeout: () {
        throw errTimeout;
      });
    }
    return completer.future;
  }

  Future<void> unsubscribe() async {
    if (_closed) return;
    _sendUnsub(sid);
    await _finalizeClose();
  }

  Future<void> autoUnsubscribe(int maxMessages) async {
    if (maxMessages <= 0) {
      await unsubscribe();
      return;
    }
    _maxMsgs = maxMessages;
    _sendUnsub(sid, maxMessages: maxMessages);
    if (_delivered >= maxMessages) {
      await unsubscribe();
    }
  }

  void _setPermissionErr(Exception err, {required bool notify}) {
    _permissionsErr = err;
    if (notify) {
      _controller.addError(err);
    }
  }

  void _clearPermissionErr() {
    _permissionsErr = null;
  }

  @override
  Future<E> drain<E>([E? futureValue]) async {
    await _drain(timeout: null);
    return Future.value(futureValue as E);
  }

  void _handleMsg(Msg msg) {
    if (_closed) return;
    var msgSize = msg.data.length;
    if (_pendingMsgsLimit > 0 && _pendingMsgs + 1 > _pendingMsgsLimit) {
      _dropped++;
      _onError?.call(errSlowConsumer);
      if (_subStatus != SubStatus.slowConsumer) {
        _subStatus = SubStatus.slowConsumer;
        _statusController.add(_subStatus);
      }
      return;
    }
    if (_pendingBytesLimit > 0 &&
        _pendingBytes + msgSize > _pendingBytesLimit) {
      _dropped++;
      _onError?.call(errSlowConsumer);
      if (_subStatus != SubStatus.slowConsumer) {
        _subStatus = SubStatus.slowConsumer;
        _statusController.add(_subStatus);
      }
      return;
    }
    // Recover from slow consumer status
    if (_subStatus == SubStatus.slowConsumer) {
      _subStatus = SubStatus.active;
      _statusController.add(_subStatus);
    }
    _delivered++;
    _pendingMsgs++;
    _pendingBytes += msgSize;
    if (_pendingMsgs > _maxPendingMsgs) _maxPendingMsgs = _pendingMsgs;
    if (_pendingBytes > _maxPendingBytes) _maxPendingBytes = _pendingBytes;
    if (_draining && _drainGraceActive) {
      _drainGraceActive = false;
      _drainGraceTimer?.cancel();
      _drainGraceTimer = null;
    }
    _controller.add(msg);
    if (_maxMsgs != null && _delivered >= _maxMsgs!) {
      unsubscribe();
    }
  }

  void deliver(Msg msg) {
    _handleMsg(msg);
  }

  void _close() {
    if (_closed) return;
    _finalizeClose();
  }

  void setPendingLimits({int? messages, int? bytes}) {
    if (messages != null) {
      _pendingMsgsLimit = messages;
    }
    if (bytes != null) {
      _pendingBytesLimit = bytes;
    }
  }

  void clearPendingLimits() {
    _pendingMsgsLimit = 0;
    _pendingBytesLimit = 0;
  }

  ({int messages, int bytes}) pendingLimits() {
    return (messages: _pendingMsgsLimit, bytes: _pendingBytesLimit);
  }

  ({int messages, int bytes}) pending() {
    return (messages: _pendingMsgs, bytes: _pendingBytes);
  }

  ({int messages, int bytes}) maxPending() {
    return (messages: _maxPendingMsgs, bytes: _maxPendingBytes);
  }

  void clearMaxPending() {
    _maxPendingMsgs = 0;
    _maxPendingBytes = 0;
  }

  int get queuedMsgs => _pendingMsgs;

  void _decrementPending(Msg msg) {
    if (_pendingMsgs > 0) {
      _pendingMsgs--;
    }
    if (_pendingBytes > 0) {
      _pendingBytes -= msg.data.length;
      if (_pendingBytes < 0) {
        _pendingBytes = 0;
      }
    }
    _maybeCompleteDrain();
  }

  Future<void> _drain({Duration? timeout}) {
    if (_closed) return Future.value();
    if (_draining) return _drainCompleter?.future ?? Future.value();
    _draining = true;
    _subStatus = SubStatus.draining;
    _statusController.add(_subStatus);
    _sendUnsub(sid);
    _drainCompleter = Completer<void>();
    _startDrainGraceTimer();
    _maybeCompleteDrain();
    if (timeout == null) {
      return _drainCompleter!.future;
    }
    return _drainCompleter!.future.timeout(timeout, onTimeout: () {
      _finalizeClose();
      return;
    });
  }

  void _maybeCompleteDrain() {
    if (!_draining) return;
    if (_pendingMsgs == 0 && !_drainGraceActive) {
      _finalizeClose().then((_) {
        if (_drainCompleter != null && !_drainCompleter!.isCompleted) {
          _drainCompleter!.complete();
        }
      });
    }
  }

  void _startDrainGraceTimer() {
    _drainGraceTimer?.cancel();
    _drainGraceActive = true;
    _drainGraceTimer = Timer(const Duration(milliseconds: 500), () {
      _drainGraceActive = false;
      _drainGraceTimer = null;
      _maybeCompleteDrain();
    });
  }

  Future<void> _finalizeClose() async {
    if (_closed) return;
    _closed = true;
    _drainGraceTimer?.cancel();
    _drainGraceTimer = null;
    _drainGraceActive = false;
    _removeSub(sid);
    await _controller.close();
    _subStatus = SubStatus.closed;
    _statusController.add(_subStatus);
    await _statusController.close();
    if (_drainCompleter != null && !_drainCompleter!.isCompleted) {
      _drainCompleter!.complete();
    }
  }
}
