import 'dart:convert';
import 'dart:typed_data';

import 'package:nats/nats.dart';
import 'package:test/test.dart';

import 'mock/mock_client.dart';

void main() {
  group('JetStream Consumer Tests', () {
    late MockClient mockClient;
    late JetStream js;

    setUp(() {
      mockClient = MockClient();
      js = JetStream(mockClient);
    });

    test('addConsumer', () async {
      var config = ConsumerConfig(durable: 'TEST_CONSUMER');

      mockClient.requestHandler = (subject, data, {headers}) async {
        expect(subject, '\$JS.API.CONSUMER.CREATE.TEST_STREAM.TEST_CONSUMER');

        var resp = {
          'stream_name': 'TEST_STREAM',
          'name': 'TEST_CONSUMER',
          'config': config.toJson(),
          'created': DateTime.now().toIso8601String(),
        };
        return Msg(
            subject: 'reply',
            data: Uint8List.fromList(utf8.encode(jsonEncode(resp))));
      };

      var info = await js.addConsumer('TEST_STREAM', config);
      expect(info.name, 'TEST_CONSUMER');
    });

    test('pullSubscribe and fetch', () async {
      // 1. consumerInfo request
      mockClient.requestHandler = (subject, data, {headers}) async {
        if (subject.contains('CONSUMER.INFO')) {
          var resp = {
            'stream_name': 'TEST_STREAM',
            'name': 'TEST_CONSUMER',
            'config': {'durable_name': 'TEST_CONSUMER'},
            'created': DateTime.now().toIso8601String(),
          };
          return Msg(
              subject: 'reply',
              data: Uint8List.fromList(utf8.encode(jsonEncode(resp))));
        }
        throw UnimplementedError('Unexpected request: $subject');
      };

      var sub = await js.pullSubscribe('TEST_STREAM', 'TEST_CONSUMER');
      expect(sub, isA<PullConsumer>());

      // 2. Fetch with noWait default (false)
      sub.fetch(batch: 5);

      expect(mockClient.published.length, 1);
      var payload = jsonDecode(utf8.decode(mockClient.published[0].data));
      expect(payload['batch'], 5);
      expect(payload['no_wait'], false);

      // Fetch with noWait=true
      sub.fetch(batch: 1, noWait: true);
      payload = jsonDecode(utf8.decode(mockClient.published[1].data));
      expect(payload['no_wait'], true);

      // 3. Simulate incoming message
      // ... (previous logic)

      // Test info()
      mockClient.requestHandler = (subject, data, {headers}) async {
        if (subject.contains('CONSUMER.INFO')) {
          // return info
          var resp = {
            'stream_name': 'TEST_STREAM',
            'name': 'TEST_CONSUMER',
            'config': {'durable_name': 'TEST_CONSUMER'},
            'created': DateTime.now().toIso8601String(),
            'num_ack_pending': 42
          };
          return Msg(
              subject: 'reply',
              data: Uint8List.fromList(utf8.encode(jsonEncode(resp))));
        }
        return Msg(subject: 'reply', data: Uint8List(0));
      };

      var updatedInfo = await sub.info();
      expect(updatedInfo.numAckPending, 42);
    });

    test('consume triggers pulls', () async {
      // Mock info to return heartbeat config if needed, or default
      mockClient.requestHandler = (subject, data, {headers}) async {
        // ... info mock ...
        var resp = {
          'stream_name': 'S',
          'name': 'C',
          'config': {'durable_name': 'C'},
          'created': DateTime.now().toIso8601String(),
        };
        return Msg(
            subject: 'reply',
            data: Uint8List.fromList(utf8.encode(jsonEncode(resp))));
      };

      var pullSub = await js.pullSubscribe('S', 'C');

      // Start consume
      var ctx = pullSub.consume((msg) {}, options: PullConsumeOptions(maxMessages: 10));

      // Should trigger initial pull
      expect(mockClient.published.length, 1);

      // Simulate messages to trigger re-pull (threshold is 5)
      // Need to find inbox
      var inbox = mockClient.subs.keys.first;
      var inboxSub = mockClient.subs[inbox]!.first;

      for (var i = 0; i < 5; i++) {
        inboxSub.deliver(Msg(
            subject: inbox, data: Uint8List.fromList(utf8.encode('msg$i'))));
      }

      await Future.delayed(Duration.zero);

      // Check pending requests
      expect(mockClient.published.length, 2); // Initial + Re-pull

      ctx.stop();
    });

    test('getConsumer returns PushConsumer if deliver_subject set', () async {
      mockClient.requestHandler = (subject, data, {headers}) async {
        var resp = {
          'stream_name': 'S',
          'name': 'C',
          'config': {'deliver_subject': 'out'},
          'created': DateTime.now().toIso8601String(),
        };
        return Msg(
            subject: 'reply',
            data: Uint8List.fromList(utf8.encode(jsonEncode(resp))));
      };

      var cons = await js.getConsumer('S', 'C');
      expect(cons, isA<PushConsumer>());
      // Should NOT subscribe yet
      expect(mockClient.subs.containsKey('out'), isFalse);

      // Start consume
      if (cons is PushConsumer) {
        var sub = await cons.consume((msg) {});
        expect(mockClient.subs.containsKey('out'), isTrue);
        sub.stop();
      }
    });
  });
}
