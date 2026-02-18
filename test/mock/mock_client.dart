import 'dart:async';
import 'dart:convert';
import 'dart:typed_data';

import 'package:nats/nats.dart';

class MockClient implements Client {
  // Mock handler for requests
  Future<Msg> Function(String subject, Uint8List data,
      {Map<String, List<String>>? headers})? requestHandler;

  // Track published
  final List<Msg> published = [];

  // Track subscriptions
  final Map<String, List<Subscription>> subs = {};
  int _sidCounter = 1;

  final StreamController<Status> _statusController =
      StreamController<Status>.broadcast();
  @override
  Stream<Status> get statusStream => _statusController.stream;

  @override
  ConnectionStats get stats => ConnectionStats();

  @override
  List<String> get servers => [];

  @override
  String? get connectedUrl => 'mock://localhost:4222';

  @override
  Map<String, dynamic>? get serverInfo => const {};

  @override
  int get maxPayload => -1;

  @override
  bool get headersSupported => true;

  @override
  List<String> get discoveredServers => const [];

  @override
  int get numSubscriptions => subs.length;

  @override
  Exception? get lastError => null;

  @override
  Status get status => Status.connected;

  @override
  Future<void> connect() async {
    return Future.value();
  }

  @override
  Future<void> flush({Duration? timeout}) async {
    return Future.value();
  }

  @override
  Future<Duration> rtt() async {
    return Duration.zero;
  }

  @override
  Future<void> drain() async {
    return Future.value();
  }

  @override
  void close() {}

  @override
  Future<Msg> request(String subject, Uint8List data,
      {Duration? timeout, Map<String, List<String>>? headers}) {
    if (requestHandler != null) {
      return requestHandler!(subject, data, headers: headers);
    }

    // Default JetStream API responses for testing
    if (subject.startsWith('\$JS.API.STREAM.INFO.')) {
      var name = subject.substring('\$JS.API.STREAM.INFO.'.length);
      return Future.value(Msg(
          subject: 'reply',
          data: Uint8List.fromList(utf8.encode(jsonEncode({
            'config': {'name': name},
            'created': DateTime.now().toIso8601String(),
            'state': {
              'messages': 0,
              'bytes': 0,
              'first_seq': 0,
              'first_ts': DateTime.now().toIso8601String(),
              'last_seq': 0,
              'last_ts': DateTime.now().toIso8601String(),
              'consumer_count': 0
            }
          })))));
    }

    if (subject.startsWith('\$JS.API.STREAM.NAMES')) {
      return Future.value(Msg(
          subject: 'reply',
          data: Uint8List.fromList(utf8.encode(jsonEncode({
            'total': 2,
            'streams': ['KV_test', 'OBJ_test']
          })))));
    }

    if (subject.startsWith('\$JS.API.CONSUMER.LIST.')) {
      return Future.value(Msg(
          subject: 'reply',
          data: Uint8List.fromList(utf8.encode(jsonEncode({
            'total': 1,
            'consumers': [
              {
                'stream_name': 'test',
                'name': 'c1',
                'config': {},
                'created': DateTime.now().toIso8601String(),
                'ts': DateTime.now().toIso8601String()
              }
            ]
          })))));
    }

    if (subject.startsWith('\$JS.API.CONSUMER.NAMES.')) {
      return Future.value(Msg(
          subject: 'reply',
          data: Uint8List.fromList(utf8.encode(jsonEncode({
            'total': 1,
            'consumers': ['c1']
          })))));
    }

    if (subject.startsWith('\$JS.ACK.')) {
      // DoubleAck support
      return Future.value(Msg(subject: 'reply', data: Uint8List(0)));
    }

    if (subject.contains('.DELETE.')) {
      return Future.value(Msg(
          subject: 'reply',
          data:
              Uint8List.fromList(utf8.encode(jsonEncode({'success': true})))));
    }

    throw UnimplementedError("MockClient request not handled: $subject");
  }

  @override
  void publish(String subject, Uint8List data,
      {String? replyTo, Map<String, List<String>>? headers}) {
    published.add(
        Msg(subject: subject, reply: replyTo, data: data, headers: headers));

    // Auto-Ack for JetStream async publish simulation
    // Only ack if it looks like a JS publish (not an internal API request)
    bool isApiRequest = subject.startsWith('\$JS.API.');

    if (!isApiRequest && replyTo != null && replyTo.startsWith('_INBOX.')) {
      // Simulate Ack
      var ackData = utf8
          .encode('{"stream":"${subject}-stream","seq":1,"duplicate":false}');
      _deliver(replyTo, Uint8List.fromList(ackData));
    }

    // Support for DoubleAck via publish (if requested via request) handled in request()
  }

  void _deliver(String subject, Uint8List data) {
    subs.forEach((pattern, list) {
      if (_matches(pattern, subject)) {
        for (var sub in list) {
          sub.deliver(Msg(subject: subject, data: data));
        }
      }
    });
  }

  bool _matches(String pattern, String subject) {
    if (pattern == subject) return true;
    if (pattern.endsWith('*')) {
      var prefix = pattern.substring(0, pattern.length - 1);
      if (subject.startsWith(prefix)) return true;
    }
    if (pattern.endsWith('>')) {
      var prefix = pattern.substring(0, pattern.length - 1);
      if (subject.startsWith(prefix)) return true;
    }
    return false;
  }

  @override
  void publishString(String subject, String str,
      {String? replyTo, Map<String, List<String>>? headers}) {
    publish(subject, Uint8List.fromList(utf8.encode(str)),
        replyTo: replyTo, headers: headers);
  }

  @override
  Subscription subscribe(String subject,
      {String? queueGroup, int? maxMessages}) {
    var sub = Subscription(
      sid: _sidCounter++,
      subject: subject,
      queueGroup: queueGroup,
      sendUnsub: (sid, {int? maxMessages}) {},
      removeSub: (sid) {
        subs[subject]?.removeWhere((s) => s.sid == sid);
      },
      onError: null,
      permissionErrOnSubscribe: false,
    );
    subs.putIfAbsent(subject, () => []).add(sub);
    if (maxMessages != null) {
      sub.autoUnsubscribe(maxMessages);
    }
    return sub;
  }

  @override
  Subscription queueSubscribe(String subject, String queueGroup,
      {int? maxMessages}) {
    return subscribe(subject, queueGroup: queueGroup, maxMessages: maxMessages);
  }

  @override
  String newInbox() => '_INBOX.${DateTime.now().microsecondsSinceEpoch}';

  @override
  void publishMsg(Msg msg) {
    publish(msg.subject, msg.data, replyTo: msg.reply, headers: msg.headers);
  }

  @override
  void publishRequest(String subject, String reply, Uint8List data,
      {Map<String, List<String>>? headers}) {
    publish(subject, data, replyTo: reply, headers: headers);
  }

  @override
  Future<Msg> requestString(String subject, String data,
      {Duration? timeout, Map<String, List<String>>? headers}) {
    return request(subject, Uint8List.fromList(utf8.encode(data)),
        timeout: timeout, headers: headers);
  }

  @override
  Future<Msg> requestMsg(Msg msg, {Duration? timeout}) {
    return request(msg.subject, msg.data,
        timeout: timeout, headers: msg.headers);
  }

  // Implement other methods as stubs or throws
  @override
  dynamic noSuchMethod(Invocation invocation) => super.noSuchMethod(invocation);
}
