import 'dart:async';
import 'dart:io';
import 'dart:typed_data';

abstract class Transport {
  Stream<Uint8List> get stream;
  void add(List<int> data);
  Future<void> close();
  Future<Transport> upgradeToTls(
      {SecurityContext? context,
      bool Function(X509Certificate cert)? onBadCertificate});
  void setTcpNoDelay(bool enabled);
  bool get isSecure;
  X509Certificate? get peerCertificate;
  String? get selectedProtocol;
}

class TcpTransport implements Transport {
  Socket _socket;

  TcpTransport(this._socket);

  @override
  bool get isSecure => _socket is SecureSocket;

  @override
  X509Certificate? get peerCertificate => _socket is SecureSocket
      ? (_socket as SecureSocket).peerCertificate
      : null;

  @override
  String? get selectedProtocol => _socket is SecureSocket
      ? (_socket as SecureSocket).selectedProtocol
      : null;

  @override
  Stream<Uint8List> get stream => _socket;

  @override
  void add(List<int> data) {
    _socket.add(data);
  }

  @override
  Future<void> close() async {
    _socket
        .destroy(); // Socket.close() is write-close. destroy() is force close?
    // nats.go uses Close(). Dart Socket.close() closes for write.
    // Usually we want to destroy or close.
    // _socket.close() returns Future.
    await _socket.close();
  }

  @override
  void setTcpNoDelay(bool enabled) {
    _socket.setOption(SocketOption.tcpNoDelay, enabled);
  }

  @override
  Future<Transport> upgradeToTls(
      {SecurityContext? context,
      bool Function(X509Certificate cert)? onBadCertificate}) async {
    // We can't upgrade if already secure?
    // SecureSocket.secure takes a socket.
    // NOTE: secure() detaches the original socket.
    var secureSocket = await SecureSocket.secure(_socket,
        context: context, onBadCertificate: onBadCertificate);
    return TcpTransport(secureSocket);
  }
}

class WsTransport implements Transport {
  final WebSocket _socket;
  final bool _secure;
  final StreamController<Uint8List> _streamController =
      StreamController<Uint8List>();

  WsTransport(this._socket, this._secure) {
    _socket.listen((data) {
      if (data is String) {
        _streamController.add(Uint8List.fromList(data.codeUnits));
      } else if (data is List<int>) {
        _streamController.add(Uint8List.fromList(data));
      }
    }, onDone: () {
      _streamController.close();
    }, onError: (e) {
      _streamController.addError(e);
    });
  }

  @override
  Stream<Uint8List> get stream => _streamController.stream;

  @override
  void add(List<int> data) {
    _socket.add(data);
  }

  @override
  Future<void> close() async {
    await _socket.close();
  }

  @override
  void setTcpNoDelay(bool enabled) {
    // No-op for WebSocket
  }

  @override
  Future<Transport> upgradeToTls(
      {SecurityContext? context,
      bool Function(X509Certificate cert)? onBadCertificate}) async {
    throw UnsupportedError(
        "TLS upgrade not supported over WebSocket (use wss://)");
  }

  @override
  bool get isSecure => _secure;

  @override
  X509Certificate? get peerCertificate => null;

  @override
  String? get selectedProtocol => null;
}
