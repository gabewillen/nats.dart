@Tags(['integration'])
import 'dart:async';

import 'package:nats/nats.dart';
import 'package:test/test.dart';

import 'integration_setup.dart';

void main() {
  group('Integration: Client Features', () {
    final container = TestainersNats();

    setUpAll(() async => await container.start());
    tearDownAll(() async => await container.stop());

    test('Flush and RTT', () async {
      final client = Client(
        options: ClientOptions(
          servers: [container.url],
          noRandomize: true,
        ),
      );

      try {
        await client.connect();
        expect(client.status, Status.connected);

        await client.flush(timeout: Duration(seconds: 2));

        var rtt = await client.rtt();
        expect(rtt.inMicroseconds, greaterThan(0));
      } finally {
        client.close();
      }
    });

    test('Stats', () async {
      final client = Client(
        options: ClientOptions(
          servers: [container.url],
          noRandomize: true,
        ),
      );

      try {
        await client.connect();

        client.publishString('foo', 'bar');
        await client.flush();

        expect(client.stats.outMsgs, 1);
        expect(client.stats.outBytes, greaterThan(0));

        var sub = client.subscribe('foo');
        var completer = Completer<void>();
        sub.listen((msg) {
          completer.complete();
        });

        client.publishString('foo', 'baz');
        await completer.future;

        expect(client.stats.inMsgs, 1);
        expect(client.stats.inBytes, greaterThan(0));
      } finally {
        client.close();
      }
    });

    test('Drain', () async {
      final client = Client(
        options: ClientOptions(
          servers: [container.url],
          noRandomize: true,
        ),
      );

      await client.connect();

      var sub = client.subscribe('drain');
      int count = 0;
      var done = Completer<void>();

      sub.listen((msg) {
        count++;
        if (count == 2) done.complete();
      });

      client.publishString('drain', '1');
      client.publishString('drain', '2');

      await client.drain();

      expect(client.status, Status.closed);
      await done.future;
      expect(count, 2);
    });
  });
}
