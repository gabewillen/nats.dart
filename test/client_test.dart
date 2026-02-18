import 'dart:convert';
import 'dart:typed_data';

import 'package:nats/nats.dart';
import 'package:test/test.dart';

void main() {
  group('Client Tests', () {
    test('Client Init', () {
      var client = Client();
      expect(client.status, Status.disconnected);
    });

    test('Client Options', () {
      var opts = ClientOptions(
        servers: ['nats://localhost:4222'],
        noRandomize: true,
        name: 'test-client',
      );
      var client = Client(options: opts);
      expect(client.status, Status.disconnected);
    });

    test('Publish while Disconnected (Buffers)', () {
      var client = Client();
      // Should not throw
      client.publishString('foo', 'bar');
      expect(client.status, Status.disconnected);
    });

    test('Subscribe returns stream', () {
      var client = Client();
      var sub = client.subscribe('foo');
      expect(sub, isA<Stream<Msg>>());
      client.close();
    });
  });

  group('Subscription Statistics', () {
    test('maxPending tracks high-water marks', () {
      var client = Client();
      var sub = client.subscribe('test.sub');

      // Initially zero
      var mp = sub.maxPending();
      expect(mp.messages, 0);
      expect(mp.bytes, 0);

      // Deliver some messages
      sub.deliver(Msg(
        subject: 'test.sub',
        data: Uint8List.fromList(utf8.encode('hello')),
      ));
      sub.deliver(Msg(
        subject: 'test.sub',
        data: Uint8List.fromList(utf8.encode('world!')),
      ));

      // Max pending should reflect peak
      mp = sub.maxPending();
      expect(mp.messages, 2);
      expect(mp.bytes, 11); // 5 + 6

      client.close();
    });

    test('clearMaxPending resets high-water marks', () {
      var client = Client();
      var sub = client.subscribe('test.sub');

      sub.deliver(Msg(
        subject: 'test.sub',
        data: Uint8List.fromList(utf8.encode('data')),
      ));

      var mp = sub.maxPending();
      expect(mp.messages, 1);
      expect(mp.bytes, 4);

      sub.clearMaxPending();

      mp = sub.maxPending();
      expect(mp.messages, 0);
      expect(mp.bytes, 0);

      client.close();
    });

    test('maxPending persists after messages consumed', () {
      var client = Client();
      var sub = client.subscribe('test.sub');

      // Deliver 3 messages
      for (var i = 0; i < 3; i++) {
        sub.deliver(Msg(
          subject: 'test.sub',
          data: Uint8List.fromList(utf8.encode('msg$i')),
        ));
      }

      // Consume them via listen
      sub.listen((msg) {});

      // Allow microtask to process
      // maxPending should still reflect peak of 3
      var mp = sub.maxPending();
      expect(mp.messages, 3);

      client.close();
    });

    test('queuedMsgs getter returns current pending count', () {
      var client = Client();
      var sub = client.subscribe('test.sub');

      expect(sub.queuedMsgs, 0);

      sub.deliver(Msg(
        subject: 'test.sub',
        data: Uint8List.fromList(utf8.encode('hello')),
      ));

      expect(sub.queuedMsgs, 1);

      sub.deliver(Msg(
        subject: 'test.sub',
        data: Uint8List.fromList(utf8.encode('world')),
      ));

      expect(sub.queuedMsgs, 2);

      // queuedMsgs should equal pendingMessages
      expect(sub.queuedMsgs, sub.pendingMessages);

      client.close();
    });

    test('queuedMsgs decreases after consumption', () async {
      var client = Client();
      var sub = client.subscribe('test.sub');

      sub.deliver(Msg(
        subject: 'test.sub',
        data: Uint8List.fromList(utf8.encode('hello')),
      ));
      sub.deliver(Msg(
        subject: 'test.sub',
        data: Uint8List.fromList(utf8.encode('world')),
      ));

      expect(sub.queuedMsgs, 2);

      // Start consuming
      var count = 0;
      sub.listen((msg) {
        count++;
      });

      // Allow microtasks to process
      await Future.delayed(Duration(milliseconds: 10));

      expect(count, 2);
      expect(sub.queuedMsgs, 0);

      client.close();
    });

    test('existing pending() method still works', () {
      var client = Client();
      var sub = client.subscribe('test.sub');

      sub.deliver(Msg(
        subject: 'test.sub',
        data: Uint8List.fromList(utf8.encode('test')),
      ));

      var p = sub.pending();
      expect(p.messages, 1);
      expect(p.bytes, 4);

      client.close();
    });
  });
}
