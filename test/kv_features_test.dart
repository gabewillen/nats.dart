import 'dart:convert';
import 'dart:typed_data';

import 'package:nats/nats.dart';
import 'package:test/test.dart';

import 'mock/mock_client.dart';

void main() {
  group('KeyValue Features', () {
    late MockClient mockClient;
    late JetStream js;
    late KeyValue kv;

    setUp(() {
      mockClient = MockClient();
      js = JetStream(mockClient);
      kv = KeyValue(js, 'TEST', 'KV_TEST', '\$KV.TEST.');
    });

    test('keys() returns all keys', () async {
      // Mock consumer creation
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

      var futureKeys = kv.keys();

      // Wait for subscription
      await Future.delayed(Duration(milliseconds: 50));

      // Find inbox
      var inbox = mockClient.subs.keys
          .firstWhere((k) => k.startsWith('_INBOX'), orElse: () => '');
      expect(inbox, isNotEmpty);

      var sub = mockClient.subs[inbox]!.first;

      // Send msg 1 (pending 1)
      var reply1 =
          '\$JS.ACK.KV_TEST.ordered_consumer.1.1.1.${DateTime.now().microsecondsSinceEpoch * 1000}.1';
      sub.deliver(Msg(
        subject: '\$KV.TEST.key1',
        reply: reply1,
        data: Uint8List.fromList(utf8.encode('val1')),
      ));

      // Send msg 2 (pending 0) -> triggers initDone
      var reply2 =
          '\$JS.ACK.KV_TEST.ordered_consumer.1.2.2.${DateTime.now().microsecondsSinceEpoch * 1000}.0';
      sub.deliver(Msg(
        subject: '\$KV.TEST.key2',
        reply: reply2,
        data: Uint8List.fromList(utf8.encode('val2')),
      ));

      var keys = await futureKeys;
      expect(keys, containsAll(['key1', 'key2']));
      expect(keys.length, 2);
    });

    test('history() returns all entries', () async {
      // Mock consumer creation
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

      var futureEntries = kv.history('key1');

      // Wait for subscription
      await Future.delayed(Duration(milliseconds: 50));

      var inbox = mockClient.subs.keys
          .firstWhere((k) => k.startsWith('_INBOX'), orElse: () => '');
      expect(inbox, isNotEmpty);
      var sub = mockClient.subs[inbox]!.first;

      // Send msg 1 (pending 0)
      var reply1 =
          '\$JS.ACK.KV_TEST.ordered_consumer.1.1.1.${DateTime.now().microsecondsSinceEpoch * 1000}.0';
      sub.deliver(Msg(
        subject: '\$KV.TEST.key1',
        reply: reply1,
        data: Uint8List.fromList(utf8.encode('val1')),
      ));

      var entries = await futureEntries;
      expect(entries.length, 1);
      expect(entries[0].key, 'key1');
      expect(entries[0].stringValue, 'val1');
    });
  });
}
