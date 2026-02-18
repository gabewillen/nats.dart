import 'dart:convert';
import 'dart:typed_data';

import 'package:nats/nats.dart';
import 'package:test/test.dart';

import 'mock/mock_client.dart';

void main() {
  group('KeyValue', () {
    late MockClient mockClient;
    late JetStream js;
    late KeyValue kv;

    setUp(() {
      mockClient = MockClient();
      js = JetStream(mockClient);
      kv = KeyValue(js, 'TEST', 'KV_TEST', '\$KV.TEST.');
    });

    test('get returns value', () async {
      mockClient.requestHandler = (subject, data, {headers}) async {
        if (subject.contains('STREAM.MSG.GET')) {
          var resp = {
            'type': 'io.nats.jetstream.api.v1.stream_msg_response',
            'message': {
              'subject': '\$KV.TEST.foo',
              'seq': 1,
              'data': base64Encode(utf8.encode('bar')),
              'time': DateTime.now().toIso8601String(),
            }
          };
          return Msg(
              subject: subject,
              data: Uint8List.fromList(utf8.encode(jsonEncode(resp))));
        }
        return Msg(subject: subject, data: Uint8List(0));
      };

      var entry = await kv.get('foo');
      expect(entry.stringValue, 'bar');
      expect(entry.revision, 1);
      expect(entry.operation, KeyValueOp.put);
    });

    test('put publishes value', () async {
      await kv.putString('foo', 'baz');

      var msg =
          mockClient.published.firstWhere((m) => m.subject == '\$KV.TEST.foo');
      expect(utf8.decode(msg.data), 'baz');
    });

    test('delete sends header', () async {
      await kv.delete('foo');

      var msg =
          mockClient.published.firstWhere((m) => m.subject == '\$KV.TEST.foo');
      expect(msg.headers?['KV-Operation']?.contains('DEL'), isTrue);
    });

    test('purge sends header', () async {
      await kv.purge('foo');

      var msg =
          mockClient.published.firstWhere((m) => m.subject == '\$KV.TEST.foo');
      expect(msg.headers?['KV-Operation']?.contains('PURGE'), isTrue);
      expect(msg.headers?['Nats-Rollup']?.contains('sub'), isTrue);
    });

    test('watch receives updates', () async {
      mockClient.requestHandler = (subject, data, {headers}) async {
        if (subject.contains('CONSUMER.CREATE') ||
            subject.contains('CONSUMER.INFO')) {
          var resp = {
            'stream_name': 'KV_TEST',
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

      var watcher = await kv.watch('foo');

      await Future.delayed(Duration(milliseconds: 100));

      var inbox = mockClient.subs.keys
          .firstWhere((k) => k.startsWith('_INBOX'), orElse: () => '');
      if (inbox.isNotEmpty) {
        var sub = mockClient.subs[inbox]!.first;
        var reply =
            '\$JS.ACK.KV_TEST.ordered_consumer.1.1.1.${DateTime.now().microsecondsSinceEpoch * 1000}.0';

        sub.deliver(Msg(
          subject: '\$KV.TEST.foo',
          reply: reply,
          data: Uint8List.fromList(utf8.encode('val')),
        ));
      }

      var entry = await watcher.stream.first;
      expect(entry, isNotNull);
      expect(entry!.stringValue, 'val');
    });
  });
}
