import 'dart:async';
import 'dart:convert';
import 'dart:typed_data';

import 'package:nats/nats.dart';
import 'package:test/test.dart';

import 'mock/mock_client.dart';

void main() {
  group('ObjectStore', () {
    late MockClient mockClient;
    late JetStream js;
    late ObjectStore os;

    setUp(() {
      mockClient = MockClient();
      js = JetStream(mockClient);
      os = ObjectStore(js, 'TEST', 'OBJ_TEST');
    });

    test('putBytes publishes chunks and meta', () async {
      mockClient.requestHandler = (subject, data, {headers}) async {
        return Msg(subject: subject, data: Uint8List(0));
      };

      var info = await os.putBytes(
          'foo', Uint8List.fromList(List.filled(1024, 65))); // 1KB

      var chunks = mockClient.published
          .where((m) => m.subject.contains('\$O.TEST.C.'))
          .length;
      var meta = mockClient.published
          .where((m) => m.subject.contains('\$O.TEST.M.'))
          .length;

      expect(chunks, 1);
      expect(meta, 1);
      expect(info.size, 1024);
      expect(info.bucket, 'TEST');
    });

    test('getInfo returns info', () async {
      mockClient.requestHandler = (subject, data, {headers}) async {
        if (subject.contains('STREAM.MSG.GET')) {
          var meta = ObjectMeta('foo');
          var info = ObjectInfo(
              bucket: 'TEST',
              nuid: '123',
              size: 1024,
              modTime: DateTime.now(),
              chunks: 1,
              digest: 'SHA-256=...',
              deleted: false,
              meta: meta);

          var resp = {
            'type': 'io.nats.jetstream.api.v1.stream_msg_response',
            'message': {
              'subject': '\$O.TEST.M.foo',
              'seq': 1,
              'data': base64Encode(utf8.encode(jsonEncode(info.toJson()))),
              'time': DateTime.now().toIso8601String(),
            }
          };
          return Msg(
              subject: subject,
              data: Uint8List.fromList(utf8.encode(jsonEncode(resp))));
        }
        return Msg(subject: subject, data: Uint8List(0));
      };

      var info = await os.getInfo('foo');
      expect(info, isNotNull);
      expect(info!.size, 1024);
    });

    test('getBytes returns data', () async {
      mockClient.requestHandler = (subject, data, {headers}) async {
        if (subject.contains('STREAM.MSG.GET')) {
          var meta = ObjectMeta('foo');
          var info = ObjectInfo(
              bucket: 'TEST',
              nuid: '123',
              size: 3,
              modTime: DateTime.now(),
              chunks: 1,
              digest: '',
              deleted: false,
              meta: meta);
          var resp = {
            'type': 'io.nats.jetstream.api.v1.stream_msg_response',
            'message': {
              'subject': '\$O.TEST.M.foo',
              'seq': 1,
              'data': base64Encode(utf8.encode(jsonEncode(info.toJson()))),
              'time': DateTime.now().toIso8601String(),
            }
          };
          return Msg(
              subject: subject,
              data: Uint8List.fromList(utf8.encode(jsonEncode(resp))));
        } else if (subject.contains('CONSUMER.CREATE') ||
            subject.contains('CONSUMER.INFO')) {
          var resp = {
            'stream_name': 'OBJ_TEST',
            'name': 'ordered_consumer',
            'config': {'durable_name': 'ordered_consumer'},
            'created': DateTime.now().toIso8601String(),
          };
          return Msg(
              subject: 'reply',
              data: Uint8List.fromList(utf8.encode(jsonEncode(resp))));
        }
        return Msg(subject: 'reply', data: Uint8List(0));
      };

      var future = os.getBytes('foo');

      await Future.delayed(Duration(milliseconds: 100));
      var inbox = mockClient.subs.keys
          .firstWhere((k) => k.startsWith('_INBOX'), orElse: () => '');
      if (inbox.isNotEmpty) {
        var sub = mockClient.subs[inbox]!.first;
        var reply =
            '\$JS.ACK.OBJ_TEST.ordered_consumer.1.1.1.${DateTime.now().microsecondsSinceEpoch * 1000}.0';
        sub.deliver(Msg(
            subject: 'foo', reply: reply, data: Uint8List.fromList([1, 2, 3])));
      }

      var bytes = await future;
      expect(bytes, [1, 2, 3]);
    });

    test('getStream returns stream of data', () async {
      mockClient.requestHandler = (subject, data, {headers}) async {
        if (subject.contains('STREAM.MSG.GET')) {
          var meta = ObjectMeta('foo');
          var info = ObjectInfo(
              bucket: 'TEST',
              nuid: '123',
              size: 6,
              modTime: DateTime.now(),
              chunks: 2,
              digest: '',
              deleted: false,
              meta: meta);
          var resp = {
            'type': 'io.nats.jetstream.api.v1.stream_msg_response',
            'message': {
              'subject': '\$O.TEST.M.foo',
              'seq': 1,
              'data': base64Encode(utf8.encode(jsonEncode(info.toJson()))),
              'time': DateTime.now().toIso8601String(),
            }
          };
          return Msg(
              subject: subject,
              data: Uint8List.fromList(utf8.encode(jsonEncode(resp))));
        } else if (subject.contains('CONSUMER.CREATE') ||
            subject.contains('CONSUMER.INFO')) {
          var resp = {
            'stream_name': 'OBJ_TEST',
            'name': 'ordered_consumer',
            'config': {'durable_name': 'ordered_consumer'},
            'created': DateTime.now().toIso8601String(),
          };
          return Msg(
              subject: 'reply',
              data: Uint8List.fromList(utf8.encode(jsonEncode(resp))));
        }
        return Msg(subject: 'reply', data: Uint8List(0));
      };

      var stream = await os.getStream('foo');
      expect(stream, isNotNull);

      var chunks = <int>[];
      var completer = Completer();

      stream!.listen((data) {
        chunks.addAll(data);
      }, onDone: () => completer.complete());

      await Future.delayed(Duration(milliseconds: 100));
      var inbox = mockClient.subs.keys
          .firstWhere((k) => k.startsWith('_INBOX'), orElse: () => '');
      if (inbox.isNotEmpty) {
        var sub = mockClient.subs[inbox]!.first;
        var ts = DateTime.now().microsecondsSinceEpoch * 1000;
        var reply1 = '\$JS.ACK.OBJ_TEST.ordered_consumer.1.1.1.$ts.0';
        var reply2 = '\$JS.ACK.OBJ_TEST.ordered_consumer.1.2.2.$ts.0';
        sub.deliver(Msg(
            subject: 'foo',
            reply: reply1,
            data: Uint8List.fromList([1, 2, 3])));
        sub.deliver(Msg(
            subject: 'foo',
            reply: reply2,
            data: Uint8List.fromList([4, 5, 6])));
      }

      await completer.future;
      expect(chunks, [1, 2, 3, 4, 5, 6]);
    });
  });
}
