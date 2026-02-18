import 'dart:async';
import 'dart:typed_data';
import 'constants.dart';
import 'transport.dart';
import 'platform.dart';

enum Status {
  disconnected,
  connected,
  closed,
  reconnecting,
  connecting,
  drainingSubs,
  drainingPubs,
  lameDuckMode
}

class ConnectionStats {
  int inMsgs = 0;
  int outMsgs = 0;
  int inBytes = 0;
  int outBytes = 0;
  int reconnects = 0;
}

class TlsConnectionState {
  final X509Certificate? peerCertificate;
  final String? selectedProtocol;

  TlsConnectionState(this.peerCertificate, this.selectedProtocol);
}

typedef ConnectionHandler = void Function();
typedef ConnectionErrorHandler = void Function(Exception? error);
typedef AsyncErrorHandler = void Function(Exception error);
typedef ReconnectDelayHandler = Duration Function(int attempts);
typedef ReconnectErrorHandler = void Function(Exception error);
typedef UserInfoHandler = ({String user, String pass}) Function();
typedef TokenHandler = String Function();
typedef UserJwtHandler = Future<String> Function();
typedef SignatureHandler = Future<Uint8List> Function(Uint8List nonce);
typedef TransportFactory = Future<Transport> Function(
    Uri uri, ClientOptions options);
typedef InProcessTransportProvider = Future<Transport> Function();
typedef SecurityContextProvider = FutureOr<SecurityContext> Function();
typedef SecurityContextHandler = FutureOr<void> Function(
    SecurityContext context);
typedef WsHeadersHandler = FutureOr<Map<String, dynamic>> Function();
typedef BadCertificateHandler = bool Function(X509Certificate cert);

class ClientOptions {
  List<String> servers;
  bool noRandomize;
  String? name;
  bool verbose;
  bool pedantic;
  bool allowReconnect;
  int maxReconnect;
  Duration reconnectWait;
  ReconnectDelayHandler? reconnectDelayHandler;
  ReconnectErrorHandler? onReconnectError;
  bool retryOnFailedConnect;
  Duration timeout;
  Duration drainTimeout;
  Duration flusherTimeout;
  Duration pingInterval;
  int maxPingsOut;
  int reconnectBufSize;
  String? user;
  String? password;
  String? token;
  UserInfoHandler? userInfoHandler;
  TokenHandler? tokenHandler;
  String? nkey;
  String? userCredentialsFile;
  Uint8List? userCredentialBytes;
  String? userJwt;
  UserJwtHandler? userJwtHandler;
  SignatureHandler? signatureHandler;
  String? userSeed;
  bool secure;
  bool noEcho;
  bool skipSubjectValidation;
  SecurityContext? securityContext;
  SecurityContextProvider? securityContextProvider;
  SecurityContextHandler? tlsCertHandler;
  SecurityContextHandler? rootCAsHandler;
  bool tlsHandshakeFirst;
  Duration reconnectJitter;
  Duration reconnectJitterTLS;
  Map<String, dynamic>? wsHeaders;
  WsHeadersHandler? wsHeadersHandler;
  bool wsCompression;
  String? wsPath;
  String inboxPrefix;
  bool useOldRequestStyle;
  bool noCallbacksAfterClientClose;
  bool permissionErrOnSubscribe;
  bool ignoreAuthErrorAbort;
  bool? tlsSkipVerify;
  BadCertificateHandler? badCertificateHandler;
  String? clientCertFile;
  String? clientKeyFile;
  TransportFactory? transportFactory;
  InProcessTransportProvider? inProcessProvider;
  ConnectionHandler? onConnected;
  ConnectionHandler? onReconnected;
  ConnectionErrorHandler? onDisconnected;
  ConnectionHandler? onClosed;
  AsyncErrorHandler? onError;
  ConnectionHandler? onDiscoveredServers;
  ConnectionHandler? onLameDuckMode;

  ClientOptions({
    this.servers = const [defaultUrl],
    this.noRandomize = false,
    this.name,
    this.verbose = false,
    this.pedantic = false,
    this.allowReconnect = true,
    this.maxReconnect = defaultMaxReconnect,
    this.reconnectWait = const Duration(seconds: defaultReconnectWait),
    this.reconnectDelayHandler,
    this.onReconnectError,
    this.retryOnFailedConnect = false,
    this.timeout = const Duration(seconds: defaultTimeout),
    this.drainTimeout = const Duration(seconds: defaultDrainTimeout),
    this.flusherTimeout = const Duration(seconds: defaultFlusherTimeout),
    this.reconnectJitter =
        const Duration(milliseconds: defaultReconnectJitterMs),
    this.reconnectJitterTLS =
        const Duration(milliseconds: defaultReconnectJitterTlsMs),
    this.pingInterval = const Duration(minutes: defaultPingInterval),
    this.maxPingsOut = defaultMaxPingsOut,
    this.reconnectBufSize = defaultReconnectBufSize,
    this.user,
    this.password,
    this.token,
    this.userInfoHandler,
    this.tokenHandler,
    this.nkey,
    this.userCredentialsFile,
    this.userCredentialBytes,
    this.userJwt,
    this.userJwtHandler,
    this.signatureHandler,
    this.userSeed,
    this.secure = false,
    this.noEcho = false,
    this.skipSubjectValidation = false,
    this.securityContext,
    this.securityContextProvider,
    this.tlsCertHandler,
    this.rootCAsHandler,
    this.tlsHandshakeFirst = false,
    this.wsHeaders,
    this.wsHeadersHandler,
    this.wsCompression = true,
    this.wsPath,
    this.inboxPrefix = defaultInboxPrefix,
    this.useOldRequestStyle = false,
    this.noCallbacksAfterClientClose = false,
    this.permissionErrOnSubscribe = false,
    this.ignoreAuthErrorAbort = false,
    this.tlsSkipVerify,
    this.badCertificateHandler,
    this.clientCertFile,
    this.clientKeyFile,
    this.transportFactory,
    this.inProcessProvider,
    this.onConnected,
    this.onReconnected,
    this.onDisconnected,
    this.onClosed,
    this.onError,
    this.onDiscoveredServers,
    this.onLameDuckMode,
  });
}

class NatsError implements Exception {
  final String message;
  const NatsError(this.message);
  @override
  String toString() => 'NatsError: $message';
}

const NatsError errConnectionClosed = NatsError('nats: connection closed');
const NatsError errConnectionDraining = NatsError('nats: connection draining');
const NatsError errDrainTimeout =
    NatsError('nats: draining connection timed out');
const NatsError errConnectionReconnecting =
    NatsError('nats: connection reconnecting');
const NatsError errSecureConnRequired =
    NatsError('nats: secure connection required');
const NatsError errSecureConnWanted =
    NatsError('nats: secure connection not available');
const NatsError errBadSubscription = NatsError('nats: invalid subscription');
const NatsError errTypeSubscription =
    NatsError('nats: invalid subscription type');
const NatsError errBadSubject = NatsError('nats: invalid subject');
const NatsError errBadQueueName = NatsError('nats: invalid queue name');
const NatsError errSlowConsumer =
    NatsError('nats: slow consumer, messages dropped');
const NatsError errTimeout = NatsError('nats: timeout');
const NatsError errBadTimeout = NatsError('nats: timeout invalid');
const NatsError errAuthorization = NatsError('nats: authorization violation');
const NatsError errAuthExpired = NatsError('nats: authentication expired');
const NatsError errAuthRevoked = NatsError('nats: authentication revoked');
const NatsError errPermissionViolation =
    NatsError('nats: permissions violation');
const NatsError errAccountAuthExpired =
    NatsError('nats: account authentication expired');
const NatsError errNoServers =
    NatsError('nats: no servers available for connection');
const NatsError errJsonParse =
    NatsError('nats: connect message, json parse error');
const NatsError errChanArg =
    NatsError('nats: argument needs to be a channel type');
const NatsError errMaxPayload = NatsError('nats: maximum payload exceeded');
const NatsError errMaxMessages = NatsError('nats: maximum messages delivered');
const NatsError errSyncSubRequired =
    NatsError('nats: illegal call on an async subscription');
const NatsError errMultipleTlsConfigs =
    NatsError('nats: multiple tls.Configs not allowed');
const NatsError errClientCertOrRootCAsRequired =
    NatsError('nats: at least one of certCB or rootCAsCB must be set');
const NatsError errNoInfoReceived =
    NatsError('nats: protocol exception, INFO not received');
const NatsError errReconnectBufExceeded =
    NatsError('nats: outbound buffer limit exceeded');
const NatsError errInvalidConnection = NatsError('nats: invalid connection');
const NatsError errInvalidMsg =
    NatsError('nats: invalid message or message nil');
const NatsError errInvalidArg = NatsError('nats: invalid argument');
const NatsError errInvalidContext = NatsError('nats: invalid context');
const NatsError errNoDeadlineContext =
    NatsError('nats: context requires a deadline');
const NatsError errNoEchoNotSupported =
    NatsError('nats: no echo option not supported by this server');
const NatsError errClientIdNotSupported =
    NatsError('nats: client ID not supported by this server');
const NatsError errUserButNoSigCb =
    NatsError('nats: user callback defined without a signature handler');
const NatsError errNkeyButNoSigCb =
    NatsError('nats: nkey defined without a signature handler');
const NatsError errNoUserCb = NatsError('nats: user callback not defined');
const NatsError errNkeyAndUser =
    NatsError('nats: user callback and nkey defined');
const NatsError errNkeysNotSupported =
    NatsError('nats: nkeys not supported by the server');
const NatsError errStaleConnection = NatsError('nats: stale connection');
const NatsError errTokenAlreadySet =
    NatsError('nats: token and token handler both set');
const NatsError errUserInfoAlreadySet =
    NatsError('nats: cannot set user info callback and user/pass');
const NatsError errMsgNotBound =
    NatsError('nats: message is not bound to subscription/connection');
const NatsError errMsgNoReply =
    NatsError('nats: message does not have a reply');
const NatsError errClientIpNotSupported =
    NatsError('nats: client IP not supported by this server');
const NatsError errDisconnected = NatsError('nats: server is disconnected');
const NatsError errHeadersNotSupported =
    NatsError('nats: headers not supported by this server');
const NatsError errBadHeaderMsg =
    NatsError('nats: message could not decode headers');
const NatsError errNoResponders =
    NatsError('nats: no responders available for request');
const NatsError errMaxConnectionsExceeded =
    NatsError('nats: server maximum connections exceeded');
const NatsError errMaxAccountConnectionsExceeded =
    NatsError('nats: maximum account active connections exceeded');
const NatsError errConnectionNotTls = NatsError('nats: connection is not tls');
const NatsError errMaxSubscriptionsExceeded =
    NatsError('nats: server maximum subscriptions exceeded');
const NatsError errWebSocketHeadersAlreadySet =
    NatsError('nats: websocket connection headers already set');
const NatsError errWebSocketRequired =
    NatsError('nats: websocket connections required on web');

enum SubStatus { active, draining, closed, slowConsumer }
