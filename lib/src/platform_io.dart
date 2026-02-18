import 'dart:io' as io;

const bool isWeb = false;

typedef SecurityContext = io.SecurityContext;
typedef X509Certificate = io.X509Certificate;
typedef Socket = io.Socket;
typedef SecureSocket = io.SecureSocket;
typedef WebSocket = io.WebSocket;
typedef File = io.File;
typedef IOSink = io.IOSink;
typedef Platform = io.Platform;

typedef CompressionOptions = io.CompressionOptions;

Future<WebSocket> connectWebSocket(
  String url, {
  Map<String, dynamic>? headers,
  bool compression = true,
}) {
  return io.WebSocket.connect(
    url,
    headers: headers,
    compression: compression
        ? io.CompressionOptions.compressionDefault
        : io.CompressionOptions.compressionOff,
  );
}

Future<Socket> connectSocket(String host, int port, {Duration? timeout}) {
  return io.Socket.connect(host, port, timeout: timeout);
}

Future<SecureSocket> connectSecureSocket(
  String host,
  int port, {
  SecurityContext? context,
  Duration? timeout,
  bool Function(X509Certificate cert)? onBadCertificate,
}) {
  return io.SecureSocket.connect(
    host,
    port,
    context: context,
    timeout: timeout,
    onBadCertificate: onBadCertificate,
  );
}

String readFileAsStringSync(String path) {
  return io.File(path).readAsStringSync();
}
