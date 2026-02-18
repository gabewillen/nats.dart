import 'dart:async';
import 'dart:convert';
import 'dart:typed_data';

import 'package:nats/nats.dart';
import 'package:test/test.dart';

import 'mock/mock_client.dart';

void main() {
  group('Micro Service', () {
    late MockClient client;

    setUp(() {
      client = MockClient();
    });

    test('Validation', () async {
      final config = ServiceConfig(name: 'invalid name', version: '1.0.0');
      expect(
          () => addService(client, config), throwsA(isA<NatsServiceError>()));

      final config2 = ServiceConfig(name: 'valid', version: 'invalid');
      expect(
          () => addService(client, config2), throwsA(isA<NatsServiceError>()));
    });

    test('Service Start & Monitoring', () async {
      final config = ServiceConfig(
        name: 'test-service',
        version: '1.0.0',
        description: 'Test Service',
      );

      final service = await addService(client, config);

      // Check internal subscriptions
      // PING: all, kind, id
      expect(client.subs.containsKey('\$SRV.PING'), isTrue);
      expect(client.subs.containsKey('\$SRV.PING.test-service'), isTrue);
      expect(
          client.subs
              .containsKey('\$SRV.PING.test-service.${service.identity.id}'),
          isTrue);

      // INFO
      expect(client.subs.containsKey('\$SRV.INFO'), isTrue);

      // STATS
      expect(client.subs.containsKey('\$SRV.STATS'), isTrue);

      // Test PING response
      final pingSub = client.subs['\$SRV.PING']!.first;
      pingSub.deliver(
          Msg(subject: '\$SRV.PING', reply: 'reply', data: Uint8List(0)));

      // Wait for event loop
      await Future.delayed(Duration.zero);

      expect(client.published.length, 1);
      final pingResp = jsonDecode(utf8.decode(client.published.first.data));
      expect(pingResp['type'], 'io.nats.micro.v1.ping_response');
      expect(pingResp['name'], 'test-service');

      // Test INFO response
      client.published.clear();
      final infoSub = client.subs['\$SRV.INFO']!.first;
      infoSub.deliver(
          Msg(subject: '\$SRV.INFO', reply: 'reply', data: Uint8List(0)));
      await Future.delayed(Duration.zero);

      expect(client.published.length, 1);
      final infoResp = jsonDecode(utf8.decode(client.published.first.data));
      expect(infoResp['type'], 'io.nats.micro.v1.info_response');
      expect(infoResp['description'], 'Test Service');
    });

    test('Endpoint Handling', () async {
      final config = ServiceConfig(name: 'test', version: '1.0.0');
      final service = await addService(client, config);

      bool handlerCalled = false;
      await service.addEndpoint('echo', (req) {
        handlerCalled = true;
        req.respond(req.data);
      });

      expect(client.subs.containsKey('echo'), isTrue);

      // Trigger request
      final sub = client.subs['echo']!.first;
      final payload = utf8.encode('hello');
      sub.deliver(Msg(
          subject: 'echo',
          reply: 'reply-inbox',
          data: Uint8List.fromList(payload)));

      await Future.delayed(Duration.zero);

      expect(handlerCalled, isTrue);
      expect(client.published.length, 1);
      expect(client.published.first.subject, 'reply-inbox');
      expect(client.published.first.data, payload);

      // Check Stats
      final stats = service.stats();
      expect(stats.endpoints.length, 1);
      expect(stats.endpoints[0].numRequests, 1);
      expect(stats.endpoints[0].processingTime > Duration.zero, isTrue);
    });

    test('Groups', () async {
      final config = ServiceConfig(name: 'test', version: '1.0.0');
      final service = await addService(client, config);

      final g1 = service.addGroup('v1');
      await g1.addEndpoint('echo', (req) {});

      final g2 = g1.addGroup('admin');
      await g2.addEndpoint('info', (req) {});

      expect(client.subs.containsKey('v1.echo'), isTrue);
      expect(client.subs.containsKey('v1.admin.info'), isTrue);
    });

    test('Handler Error', () async {
      final config = ServiceConfig(name: 'test', version: '1.0.0');
      final service = await addService(client, config);

      await service.addEndpoint('fail', (req) {
        throw Exception('Boom');
      });

      client.published.clear();
      final sub = client.subs['fail']!.first;
      sub.deliver(Msg(subject: 'fail', reply: 'reply', data: Uint8List(0)));

      await Future.delayed(Duration(milliseconds: 50));

      // Should publish error response
      expect(client.published.length, 1);

      final stats = service.stats();
      expect(stats.endpoints[0].numErrors, 1);
      expect(stats.endpoints[0].lastError, contains('Boom'));
    });

    test('Queue Groups', () async {
      final config = ServiceConfig(
          name: 'test', version: '1.0.0', queueGroup: 'default-q');
      final service = await addService(client, config);

      // Default
      await service.addEndpoint('e1', (req) {});
      // We can't verify queue group with MockClient.subscribe easily as it doesn't store it in 'subs' map keys.
    });

    test('Stop Service', () async {
      final config = ServiceConfig(name: 'test', version: '1.0.0');
      final service = await addService(client, config);

      await service.addEndpoint('e1', (req) {});

      expect(service.stopped, isFalse);
      await service.stop();
      expect(service.stopped, isTrue);
    });
  });
}
