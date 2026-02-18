@Tags(['integration'])
import 'package:nats/nats.dart';
import 'package:test/test.dart';

import 'integration_setup.dart';

void main() {
  group('Integration: JetStream', () {
    final container = TestainersNats();

    setUpAll(() async => await container.start());
    tearDownAll(() async => await container.stop());

    test('Flow Control', () async {
      final client = Client(
        options: ClientOptions(
          servers: [container.url],
          noRandomize: true,
        ),
      );

      try {
        await client.connect();
        final js = JetStream(client);

        await js.addStream(StreamConfig(
          name: 'TEST_STREAM',
          subjects: ['events.>'],
        ));

        for (var i = 0; i < 10; i++) {
          await js.publishString('events.1', 'msg$i');
        }

        await js.addConsumer(
          'TEST_STREAM',
          ConsumerConfig(
            durable: 'test_consumer',
            ackPolicy: AckPolicy.explicit,
          ),
        );

        final consumer =
            await js.pullSubscribe('TEST_STREAM', 'test_consumer');

        final sub = consumer.fetch(batch: 10, timeout: Duration(seconds: 5));

        int count = 0;
        await for (var m in sub) {
          await m.ack();
          count++;
          if (count >= 10) break;
        }

        expect(count, 10);
      } finally {
        client.close();
      }
    });
  });
}
