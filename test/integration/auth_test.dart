@Tags(['integration'])
import 'package:nats/nats.dart';
import 'package:test/test.dart';

import 'integration_setup.dart';

void main() {
  group('Integration: Auth', () {
    late TestainersNats container;

    test('Connect with valid credentials', () async {
      container = TestainersNats(
        extraArgs: ['--user', 'admin', '--pass', 's3cr3t'],
      );
      await container.start();

      final client = Client(
        options: ClientOptions(
          servers: [container.url],
          user: 'admin',
          password: 's3cr3t',
          noRandomize: true,
        ),
      );

      try {
        await client.connect();
        expect(client.status, Status.connected);
      } finally {
        client.close();
        await container.stop();
      }
    });

    test('Connect with invalid credentials', () async {
      container = TestainersNats(
        extraArgs: ['--user', 'admin', '--pass', 's3cr3t'],
      );
      await container.start();

      final client = Client(
        options: ClientOptions(
          servers: [container.url],
          user: 'admin',
          password: 'wrong',
          noRandomize: true,
          maxReconnect: 0,
        ),
      );

      try {
        await expectLater(client.connect(), throwsA(isA<NatsError>()));
      } finally {
        client.close();
        await container.stop();
      }
    });
  });
}
