@Tags(['integration'])
import 'dart:async';
import 'package:nats/nats.dart';
import 'package:test/test.dart';

import 'integration_setup.dart';

void main() {
  group('Integration: Reconnect', () {
    test('Reconnect buffers messages', () async {
      // Use a fixed port so we can restart on the same port.
      final port = 14224;
      var container = TestainersNats(port: port);
      await container.start();

      final client = Client(
        options: ClientOptions(
          servers: ['nats://127.0.0.1:$port'],
          reconnectWait: Duration(milliseconds: 200),
          noRandomize: true,
        ),
      );

      try {
        await client.connect();
        expect(client.status, Status.connected);

        final sub = client.subscribe('foo');
        final received = <String>[];
        final subDone = Completer<void>();

        sub.listen((msg) {
          received.add(msg.stringData);
          if (received.length == 2) subDone.complete();
        });

        client.publishString('foo', 'msg1');

        // Kill server
        await container.stop();

        await Future.delayed(Duration(milliseconds: 500));

        // Publish while disconnected (should buffer)
        client.publishString('foo', 'msg2');

        // Restart server on same port
        container = TestainersNats(port: port);
        await container.start();

        await subDone.future.timeout(Duration(seconds: 10));

        expect(received, equals(['msg1', 'msg2']));
      } finally {
        client.close();
        await container.stop();
      }
    });
  });
}
