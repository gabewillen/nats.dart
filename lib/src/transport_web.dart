import 'dart:async';
import 'dart:html' as html;
import 'dart:typed_data';

import 'platform.dart';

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
  TcpTransport(Object? _) {
    throw UnsupportedError('TCP transport not supported on web');
  }

  @override
  Stream<Uint8List> get stream => Stream.empty();

  @override
  void add(List<int> data) {
    throw UnsupportedError('TCP transport not supported on web');
  }

  @override
  Future<void> close() async {}

  @override
  Future<Transport> upgradeToTls(
      {SecurityContext? context,
      bool Function(X509Certificate cert)? onBadCertificate}) async {
    throw UnsupportedError('TLS upgrade not supported on web');
  }

  @override
  void setTcpNoDelay(bool enabled) {}

  @override
  bool get isSecure => false;

  @override
  X509Certificate? get peerCertificate => null;

  @override
  String? get selectedProtocol => null;
}

class WsTransport implements Transport {
  final html.WebSocket _socket;
  final bool _secure;
  final StreamController<Uint8List> _streamController =
      StreamController<Uint8List>();

  WsTransport(this._socket, this._secure) {
    _socket.binaryType = 'arraybuffer';
    _socket.onMessage.listen((event) {
      final data = event.data;
      if (data is ByteBuffer) {
        _streamController.add(Uint8List.view(data));
        return;
      }
      if (data is Uint8List) {
        _streamController.add(data);
        return;
      }
      if (data is List<int>) {
        _streamController.add(Uint8List.fromList(data));
        return;
      }
      if (data is String) {
        _streamController.add(Uint8List.fromList(data.codeUnits));
        return;
      }
      if (data is html.Blob) {
        final reader = html.FileReader();
        reader.onLoad.first.then((_) {
          final result = reader.result;
          if (result is ByteBuffer) {
            _streamController.add(Uint8List.view(result));
          } else if (result is Uint8List) {
            _streamController.add(result);
          }
        });
        reader.onError.first.then((error) {
          _streamController.addError(error ?? 'blob_read_error');
        });
        reader.readAsArrayBuffer(data);
        return;
      }
    });
    _socket.onClose.listen((_) {
      _streamController.close();
    });
    _socket.onError.listen((error) {
      _streamController.addError(error ?? 'websocket_error');
    });
  }

  @override
  Stream<Uint8List> get stream => _streamController.stream;

  @override
  void add(List<int> data) {
    if (_socket.readyState != html.WebSocket.OPEN) {
      return;
    }
    _socket.send(Uint8List.fromList(data));
  }

  @override
  Future<void> close() async {
    _socket.close();
    await _streamController.close();
  }

  @override
  Future<Transport> upgradeToTls(
      {SecurityContext? context,
      bool Function(X509Certificate cert)? onBadCertificate}) async {
    throw UnsupportedError('TLS upgrade not supported over WebSocket');
  }

  @override
  void setTcpNoDelay(bool enabled) {}

  @override
  bool get isSecure => _secure;

  @override
  X509Certificate? get peerCertificate => null;

  @override
  String? get selectedProtocol => null;
}
