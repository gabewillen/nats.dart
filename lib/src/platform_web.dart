import 'dart:async';
import 'dart:html' as html;
import 'dart:typed_data';

const bool isWeb = true;

class SecurityContext {
  void useCertificateChain(String _) {
    throw UnsupportedError('SecurityContext not supported on web');
  }

  void usePrivateKey(String _) {
    throw UnsupportedError('SecurityContext not supported on web');
  }
}

class X509Certificate {
  const X509Certificate();
}

class Platform {
  static const String pathSeparator = '/';
}

class IOSink {
  Future addStream(Stream<List<int>> _) {
    throw UnsupportedError('File IO not supported on web');
  }

  Future close() async {}
}

class File {
  File(this.path);

  final String path;

  Stream<List<int>> openRead([int? start, int? end]) {
    throw UnsupportedError('File IO not supported on web');
  }

  IOSink openWrite({Object? mode, Object? encoding}) {
    throw UnsupportedError('File IO not supported on web');
  }
}

Future<html.WebSocket> connectWebSocket(
  String url, {
  Map<String, dynamic>? headers,
  bool compression = true,
}) async {
  if (headers != null && headers.isNotEmpty) {
    throw UnsupportedError('WebSocket headers not supported on web');
  }
  final ws = html.WebSocket(url);
  ws.binaryType = 'arraybuffer';
  await Future.any([
    ws.onOpen.first,
    ws.onError.first.then((event) {
      throw StateError('WebSocket error: $event');
    }),
    ws.onClose.first.then((event) {
      throw StateError(
        'WebSocket closed: code=${event.code} reason=${event.reason}',
      );
    }),
  ]);
  return ws;
}

Future<dynamic> connectSocket(String host, int port, {Duration? timeout}) {
  throw UnsupportedError('TCP sockets not supported on web');
}

Future<dynamic> connectSecureSocket(
  String host,
  int port, {
  SecurityContext? context,
  Duration? timeout,
  bool Function(X509Certificate cert)? onBadCertificate,
}) {
  throw UnsupportedError('TLS over TCP not supported on web');
}

String readFileAsStringSync(String path) {
  throw UnsupportedError('File system not supported on web');
}
