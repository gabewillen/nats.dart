@Tags(['integration'])
import 'dart:async';
import 'dart:convert';
import 'dart:typed_data';

import 'package:nats/nats.dart';
import 'package:test/test.dart';

import 'integration_setup.dart';

void main() {
  final container = TestainersNats();

  setUpAll(() async => await container.start());
  tearDownAll(() async => await container.stop());

  // ---------------------------------------------------------------------------
  // Core Client
  // ---------------------------------------------------------------------------
  group('Core Client', () {
    test('connect and status', () async {
      final client = Client(
        options: ClientOptions(
          servers: [container.url],
          noRandomize: true,
        ),
      );
      await client.connect();
      expect(client.status, Status.connected);
      client.close();
      expect(client.status, Status.closed);
    });

    test('pub/sub', () async {
      final client = Client(
        options: ClientOptions(
          servers: [container.url],
          noRandomize: true,
        ),
      );
      await client.connect();

      try {
        final sub = client.subscribe('test.pubsub');
        final completer = Completer<Msg>();
        sub.listen((msg) {
          if (!completer.isCompleted) completer.complete(msg);
        });

        client.publishString('test.pubsub', 'hello');
        final msg = await completer.future.timeout(Duration(seconds: 5));
        expect(msg.stringData, 'hello');
        expect(msg.subject, 'test.pubsub');
      } finally {
        client.close();
      }
    });

    test('request/reply', () async {
      final client = Client(
        options: ClientOptions(
          servers: [container.url],
          noRandomize: true,
        ),
      );
      await client.connect();

      try {
        final sub = client.subscribe('test.reqreply');
        sub.listen((msg) {
          msg.respondString('world');
        });

        final reply = await client.requestString('test.reqreply', 'hello',
            timeout: Duration(seconds: 5));
        expect(reply.stringData, 'world');
      } finally {
        client.close();
      }
    });

    test('flush', () async {
      final client = Client(
        options: ClientOptions(
          servers: [container.url],
          noRandomize: true,
        ),
      );
      await client.connect();
      try {
        await client.flush(timeout: Duration(seconds: 2));
      } finally {
        client.close();
      }
    });

    test('RTT', () async {
      final client = Client(
        options: ClientOptions(
          servers: [container.url],
          noRandomize: true,
        ),
      );
      await client.connect();
      try {
        final rtt = await client.rtt();
        expect(rtt.inMicroseconds, greaterThan(0));
      } finally {
        client.close();
      }
    });

    test('stats', () async {
      final client = Client(
        options: ClientOptions(
          servers: [container.url],
          noRandomize: true,
        ),
      );
      await client.connect();
      try {
        client.publishString('test.stats', 'data');
        await client.flush();
        expect(client.stats.outMsgs, greaterThanOrEqualTo(1));
        expect(client.stats.outBytes, greaterThan(0));
      } finally {
        client.close();
      }
    });

    test('drain', () async {
      final client = Client(
        options: ClientOptions(
          servers: [container.url],
          noRandomize: true,
        ),
      );
      await client.connect();

      final sub = client.subscribe('test.drain');
      int count = 0;
      sub.listen((_) => count++);

      client.publishString('test.drain', 'a');
      client.publishString('test.drain', 'b');

      await client.drain();
      expect(client.status, Status.closed);
      expect(count, 2);
    });

    test('server introspection getters', () async {
      final client = Client(
        options: ClientOptions(
          servers: [container.url],
          noRandomize: true,
        ),
      );
      await client.connect();
      try {
        expect(client.connectedServerId, isNotNull);
        expect(client.connectedServerId, isNotEmpty);
        expect(client.connectedServerVersion, isNotNull);
        expect(client.connectedUrl, isNotNull);
        expect(client.maxPayload, greaterThan(0));
        expect(client.headersSupported, isTrue);
      } finally {
        client.close();
      }
    });
  });

  // ---------------------------------------------------------------------------
  // JetStream Streams
  // ---------------------------------------------------------------------------
  group('JetStream Streams', () {
    late Client client;
    late JetStream js;

    setUp(() async {
      client = Client(
        options: ClientOptions(
          servers: [container.url],
          noRandomize: true,
        ),
      );
      await client.connect();
      js = JetStream(client);
    });

    tearDown(() => client.close());

    test('addStream and streamInfo', () async {
      final info = await js.addStream(StreamConfig(
        name: 'E2E_STREAMS_1',
        subjects: ['e2e.streams.1.>'],
        storage: StorageType.memory,
      ));
      expect(info.config.name, 'E2E_STREAMS_1');

      final fetched = await js.streamInfo('E2E_STREAMS_1');
      expect(fetched.config.name, 'E2E_STREAMS_1');
      expect(fetched.config.subjects, contains('e2e.streams.1.>'));

      await js.deleteStream('E2E_STREAMS_1');
    });

    test('updateStream', () async {
      await js.addStream(StreamConfig(
        name: 'E2E_STREAMS_2',
        subjects: ['e2e.streams.2.>'],
        storage: StorageType.memory,
      ));

      final updated = await js.updateStream(StreamConfig(
        name: 'E2E_STREAMS_2',
        subjects: ['e2e.streams.2.>'],
        description: 'updated',
        storage: StorageType.memory,
      ));
      expect(updated.config.description, 'updated');

      await js.deleteStream('E2E_STREAMS_2');
    });

    test('listStreams and streamNames', () async {
      await js.addStream(StreamConfig(
        name: 'E2E_STREAMS_3A',
        subjects: ['e2e.streams.3a.>'],
        storage: StorageType.memory,
      ));
      await js.addStream(StreamConfig(
        name: 'E2E_STREAMS_3B',
        subjects: ['e2e.streams.3b.>'],
        storage: StorageType.memory,
      ));

      final names = await js.streamNames();
      expect(names, containsAll(['E2E_STREAMS_3A', 'E2E_STREAMS_3B']));

      final streams = await js.listStreams();
      final streamNames = streams.map((s) => s.config.name).toList();
      expect(streamNames, containsAll(['E2E_STREAMS_3A', 'E2E_STREAMS_3B']));

      await js.deleteStream('E2E_STREAMS_3A');
      await js.deleteStream('E2E_STREAMS_3B');
    });

    test('deleteStream', () async {
      await js.addStream(StreamConfig(
        name: 'E2E_STREAMS_4',
        subjects: ['e2e.streams.4.>'],
        storage: StorageType.memory,
      ));

      final deleted = await js.deleteStream('E2E_STREAMS_4');
      expect(deleted, isTrue);
    });

    test('purgeStream', () async {
      await js.addStream(StreamConfig(
        name: 'E2E_STREAMS_5',
        subjects: ['e2e.streams.5.>'],
        storage: StorageType.memory,
      ));

      await js.publishString('e2e.streams.5.a', 'data1');
      await js.publishString('e2e.streams.5.b', 'data2');

      var info = await js.streamInfo('E2E_STREAMS_5');
      expect(info.state.messages, 2);

      await js.purgeStream('E2E_STREAMS_5');

      info = await js.streamInfo('E2E_STREAMS_5');
      expect(info.state.messages, 0);

      await js.deleteStream('E2E_STREAMS_5');
    });

    test('getMsg and deleteMsg', () async {
      await js.addStream(StreamConfig(
        name: 'E2E_STREAMS_6',
        subjects: ['e2e.streams.6.>'],
        storage: StorageType.memory,
      ));

      final pa = await js.publishString('e2e.streams.6.a', 'payload');
      final msg = await js.getMsg('E2E_STREAMS_6', pa.seq);
      expect(utf8.decode(msg.data), 'payload');
      expect(msg.subject, 'e2e.streams.6.a');

      final deleted = await js.deleteMsg('E2E_STREAMS_6', pa.seq);
      expect(deleted, isTrue);

      await js.deleteStream('E2E_STREAMS_6');
    });

    test('secureDeleteMsg', () async {
      await js.addStream(StreamConfig(
        name: 'E2E_STREAMS_7',
        subjects: ['e2e.streams.7.>'],
        storage: StorageType.memory,
      ));

      final pa = await js.publishString('e2e.streams.7.a', 'secret');
      final deleted = await js.secureDeleteMsg('E2E_STREAMS_7', pa.seq);
      expect(deleted, isTrue);

      await js.deleteStream('E2E_STREAMS_7');
    });
  });

  // ---------------------------------------------------------------------------
  // JetStream Consumers
  // ---------------------------------------------------------------------------
  group('JetStream Consumers', () {
    late Client client;
    late JetStream js;

    setUp(() async {
      client = Client(
        options: ClientOptions(
          servers: [container.url],
          noRandomize: true,
        ),
      );
      await client.connect();
      js = JetStream(client);
    });

    tearDown(() => client.close());

    test('addConsumer and consumerInfo', () async {
      await js.addStream(StreamConfig(
        name: 'E2E_CONS_1',
        subjects: ['e2e.cons.1.>'],
        storage: StorageType.memory,
      ));

      final info = await js.addConsumer(
        'E2E_CONS_1',
        ConsumerConfig(
          durable: 'consumer1',
          ackPolicy: AckPolicy.explicit,
        ),
      );
      expect(info.name, 'consumer1');

      final fetched = await js.consumerInfo('E2E_CONS_1', 'consumer1');
      expect(fetched.name, 'consumer1');
      expect(fetched.stream, 'E2E_CONS_1');

      await js.deleteStream('E2E_CONS_1');
    });

    test('listConsumers and consumerNames', () async {
      await js.addStream(StreamConfig(
        name: 'E2E_CONS_2',
        subjects: ['e2e.cons.2.>'],
        storage: StorageType.memory,
      ));

      await js.addConsumer(
        'E2E_CONS_2',
        ConsumerConfig(durable: 'consA', ackPolicy: AckPolicy.explicit),
      );
      await js.addConsumer(
        'E2E_CONS_2',
        ConsumerConfig(durable: 'consB', ackPolicy: AckPolicy.explicit),
      );

      final names = await js.consumerNames('E2E_CONS_2');
      expect(names, containsAll(['consA', 'consB']));

      final consumers = await js.listConsumers('E2E_CONS_2');
      expect(consumers.map((c) => c.name), containsAll(['consA', 'consB']));

      await js.deleteStream('E2E_CONS_2');
    });

    test('deleteConsumer', () async {
      await js.addStream(StreamConfig(
        name: 'E2E_CONS_3',
        subjects: ['e2e.cons.3.>'],
        storage: StorageType.memory,
      ));

      await js.addConsumer(
        'E2E_CONS_3',
        ConsumerConfig(durable: 'toDelete', ackPolicy: AckPolicy.explicit),
      );

      final deleted = await js.deleteConsumer('E2E_CONS_3', 'toDelete');
      expect(deleted, isTrue);

      await js.deleteStream('E2E_CONS_3');
    });

    test('pauseConsumer and resumeConsumer', () async {
      await js.addStream(StreamConfig(
        name: 'E2E_CONS_4',
        subjects: ['e2e.cons.4.>'],
        storage: StorageType.memory,
      ));

      await js.addConsumer(
        'E2E_CONS_4',
        ConsumerConfig(durable: 'pausable', ackPolicy: AckPolicy.explicit),
      );

      final pauseUntil = DateTime.now().toUtc().add(Duration(hours: 1));
      final pauseResp =
          await js.pauseConsumer('E2E_CONS_4', 'pausable', pauseUntil);
      expect(pauseResp.paused, isTrue);

      final resumeResp =
          await js.resumeConsumer('E2E_CONS_4', 'pausable');
      expect(resumeResp.paused, isFalse);

      await js.deleteStream('E2E_CONS_4');
    });
  });

  // ---------------------------------------------------------------------------
  // JetStream Publish
  // ---------------------------------------------------------------------------
  group('JetStream Publish', () {
    late Client client;
    late JetStream js;

    setUp(() async {
      client = Client(
        options: ClientOptions(
          servers: [container.url],
          noRandomize: true,
        ),
      );
      await client.connect();
      js = JetStream(client);
    });

    tearDown(() => client.close());

    test('publish and PubAck fields', () async {
      await js.addStream(StreamConfig(
        name: 'E2E_PUB_1',
        subjects: ['e2e.pub.1.>'],
        storage: StorageType.memory,
      ));

      final pa = await js.publishString('e2e.pub.1.a', 'hello');
      expect(pa.stream, 'E2E_PUB_1');
      expect(pa.seq, greaterThan(0));
      expect(pa.duplicate, isFalse);

      await js.deleteStream('E2E_PUB_1');
    });

    test('publish with PubOpts', () async {
      await js.addStream(StreamConfig(
        name: 'E2E_PUB_2',
        subjects: ['e2e.pub.2.>'],
        storage: StorageType.memory,
      ));

      final pa1 = await js.publishString('e2e.pub.2.a', 'msg1',
          opts: PubOpts(
            msgId: 'unique-1',
            expectStream: 'E2E_PUB_2',
          ));
      expect(pa1.seq, 1);

      final pa2 = await js.publishString('e2e.pub.2.a', 'msg2',
          opts: PubOpts(expectLastSequence: pa1.seq));
      expect(pa2.seq, 2);

      await js.deleteStream('E2E_PUB_2');
    });

    test('publish with duplicate msgId', () async {
      await js.addStream(StreamConfig(
        name: 'E2E_PUB_3',
        subjects: ['e2e.pub.3.>'],
        storage: StorageType.memory,
      ));

      await js.publishString('e2e.pub.3.a', 'first',
          opts: PubOpts(msgId: 'dup-test'));
      final pa2 = await js.publishString('e2e.pub.3.a', 'second',
          opts: PubOpts(msgId: 'dup-test'));
      expect(pa2.duplicate, isTrue);

      await js.deleteStream('E2E_PUB_3');
    });
  });

  // ---------------------------------------------------------------------------
  // JetStream Pull Subscribe
  // ---------------------------------------------------------------------------
  group('JetStream Pull Subscribe', () {
    late Client client;
    late JetStream js;

    setUp(() async {
      client = Client(
        options: ClientOptions(
          servers: [container.url],
          noRandomize: true,
        ),
      );
      await client.connect();
      js = JetStream(client);
    });

    tearDown(() => client.close());

    test('pullSubscribe and fetch', () async {
      await js.addStream(StreamConfig(
        name: 'E2E_PULL_1',
        subjects: ['e2e.pull.1.>'],
        storage: StorageType.memory,
      ));

      for (var i = 0; i < 5; i++) {
        await js.publishString('e2e.pull.1.a', 'msg$i');
      }

      await js.addConsumer(
        'E2E_PULL_1',
        ConsumerConfig(durable: 'puller', ackPolicy: AckPolicy.explicit),
      );

      final consumer = await js.pullSubscribe('E2E_PULL_1', 'puller');
      final msgs = <String>[];

      await for (var m in consumer.fetch(batch: 5, timeout: Duration(seconds: 5))) {
        msgs.add(m.stringData);
        await m.ack();
      }

      expect(msgs.length, 5);
      expect(msgs, ['msg0', 'msg1', 'msg2', 'msg3', 'msg4']);

      await js.deleteStream('E2E_PULL_1');
    });

    test('fetchNoWait', () async {
      await js.addStream(StreamConfig(
        name: 'E2E_PULL_2',
        subjects: ['e2e.pull.2.>'],
        storage: StorageType.memory,
      ));

      await js.publishString('e2e.pull.2.a', 'single');

      await js.addConsumer(
        'E2E_PULL_2',
        ConsumerConfig(durable: 'nowait', ackPolicy: AckPolicy.explicit),
      );

      final consumer = await js.pullSubscribe('E2E_PULL_2', 'nowait');
      final msgs = <String>[];

      await for (var m in consumer.fetchNoWait(10, timeout: Duration(seconds: 3))) {
        msgs.add(m.stringData);
        await m.ack();
      }

      expect(msgs, ['single']);

      await js.deleteStream('E2E_PULL_2');
    });

    test('consume with callback', () async {
      await js.addStream(StreamConfig(
        name: 'E2E_PULL_3',
        subjects: ['e2e.pull.3.>'],
        storage: StorageType.memory,
      ));

      for (var i = 0; i < 3; i++) {
        await js.publishString('e2e.pull.3.a', 'c$i');
      }

      await js.addConsumer(
        'E2E_PULL_3',
        ConsumerConfig(durable: 'cbConsumer', ackPolicy: AckPolicy.explicit),
      );

      final consumer = await js.pullSubscribe('E2E_PULL_3', 'cbConsumer');
      final msgs = <String>[];
      final done = Completer<void>();

      final ctx = consumer.consume((msg) {
        msgs.add(msg.stringData);
        msg.ack();
        if (msgs.length == 3 && !done.isCompleted) done.complete();
      }, options: PullConsumeOptions(maxMessages: 10, expires: Duration(seconds: 5)));

      await done.future.timeout(Duration(seconds: 10));
      ctx.stop();

      expect(msgs, ['c0', 'c1', 'c2']);

      await js.deleteStream('E2E_PULL_3');
    });
  });

  // ---------------------------------------------------------------------------
  // JetStream Push Subscribe
  // ---------------------------------------------------------------------------
  group('JetStream Push Subscribe', () {
    late Client client;
    late JetStream js;

    setUp(() async {
      client = Client(
        options: ClientOptions(
          servers: [container.url],
          noRandomize: true,
        ),
      );
      await client.connect();
      js = JetStream(client);
    });

    tearDown(() => client.close());

    test('createPushConsumer and consume', () async {
      await js.addStream(StreamConfig(
        name: 'E2E_PUSH_1',
        subjects: ['e2e.push.1.>'],
        storage: StorageType.memory,
      ));

      final deliverSubject = '_PUSH.${Nuid.nextGlobal()}';
      final consumerInfo = await js.createPushConsumer(
        'E2E_PUSH_1',
        ConsumerConfig(
          durable: 'pushCons',
          deliverSubject: deliverSubject,
          ackPolicy: AckPolicy.explicit,
        ),
      );
      expect(consumerInfo.config.deliverSubject, deliverSubject);

      final pushConsumer = PushConsumer(
        client,
        'E2E_PUSH_1',
        'pushCons',
        consumerInfo,
      );

      final msgs = <String>[];
      final done = Completer<void>();

      final pushSub = await pushConsumer.consume((msg) {
        msgs.add(msg.stringData);
        msg.ack();
        if (msgs.length == 3 && !done.isCompleted) done.complete();
      });

      for (var i = 0; i < 3; i++) {
        await js.publishString('e2e.push.1.a', 'push$i');
      }

      await done.future.timeout(Duration(seconds: 10));
      pushSub.stop();

      expect(msgs, ['push0', 'push1', 'push2']);

      await js.deleteStream('E2E_PUSH_1');
    });

    test('ConsumeContext stop and closed', () async {
      await js.addStream(StreamConfig(
        name: 'E2E_PUSH_2',
        subjects: ['e2e.push.2.>'],
        storage: StorageType.memory,
      ));

      final deliverSubject = '_PUSH.${Nuid.nextGlobal()}';
      final consumerInfo = await js.createPushConsumer(
        'E2E_PUSH_2',
        ConsumerConfig(
          durable: 'pushCons2',
          deliverSubject: deliverSubject,
          ackPolicy: AckPolicy.none,
        ),
      );

      final pushConsumer = PushConsumer(
        client,
        'E2E_PUSH_2',
        'pushCons2',
        consumerInfo,
      );

      final pushSub = await pushConsumer.consume((_) {});
      pushSub.stop();
      await pushSub.closed;

      await js.deleteStream('E2E_PUSH_2');
    });
  });

  // ---------------------------------------------------------------------------
  // JetStream Ordered Consumer
  // ---------------------------------------------------------------------------
  group('JetStream Ordered Consumer', () {
    late Client client;
    late JetStream js;

    setUp(() async {
      client = Client(
        options: ClientOptions(
          servers: [container.url],
          noRandomize: true,
        ),
      );
      await client.connect();
      js = JetStream(client);
    });

    tearDown(() => client.close());

    test('orderedConsumer consume', () async {
      await js.addStream(StreamConfig(
        name: 'E2E_ORDERED_1',
        subjects: ['e2e.ordered.1.>'],
        storage: StorageType.memory,
      ));

      for (var i = 0; i < 5; i++) {
        await js.publishString('e2e.ordered.1.a', 'ord$i');
      }

      final consumer =
          await js.orderedConsumer('E2E_ORDERED_1') as OrderedConsumer;
      final msgs = <String>[];
      final done = Completer<void>();

      final ctx = consumer.consume((msg) {
        msgs.add(msg.stringData);
        if (msgs.length == 5 && !done.isCompleted) done.complete();
      });

      await done.future.timeout(Duration(seconds: 10));
      ctx.stop();

      expect(msgs, ['ord0', 'ord1', 'ord2', 'ord3', 'ord4']);

      await js.deleteStream('E2E_ORDERED_1');
    });
  });

  // ---------------------------------------------------------------------------
  // KeyValue
  // ---------------------------------------------------------------------------
  group('KeyValue', () {
    late Client client;
    late JetStream js;

    setUp(() async {
      client = Client(
        options: ClientOptions(
          servers: [container.url],
          noRandomize: true,
        ),
      );
      await client.connect();
      js = JetStream(client);
    });

    tearDown(() => client.close());

    test('createKeyValue, put, get, delete', () async {
      final kv = await js.createKeyValue(KeyValueConfig(
        bucket: 'e2ekv1',
        history: 5,
        storage: StorageType.memory,
      ));

      final rev = await kv.putString('key1', 'value1');
      expect(rev, greaterThan(0));

      final entry = await kv.get('key1');
      expect(entry.stringValue, 'value1');
      expect(entry.key, 'key1');
      expect(entry.bucket, 'e2ekv1');

      await kv.delete('key1');
      await expectLater(kv.get('key1'), throwsA(isA<NatsError>()));

      await js.deleteKeyValue('e2ekv1');
    });

    test('purge key', () async {
      final kv = await js.createKeyValue(KeyValueConfig(
        bucket: 'e2ekv2',
        history: 5,
        storage: StorageType.memory,
      ));

      await kv.putString('k', 'v1');
      await kv.putString('k', 'v2');
      await kv.putString('k', 'v3');

      await kv.purge('k');
      await expectLater(kv.get('k'), throwsA(isA<NatsError>()));

      await js.deleteKeyValue('e2ekv2');
    });

    test('keys and listKeys', () async {
      final kv = await js.createKeyValue(KeyValueConfig(
        bucket: 'e2ekv3',
        storage: StorageType.memory,
      ));

      await kv.putString('a', '1');
      await kv.putString('b', '2');
      await kv.putString('c', '3');

      final keys = await kv.keys();
      expect(keys, unorderedEquals(['a', 'b', 'c']));

      final listed = <String>[];
      await for (var key in kv.listKeys()) {
        listed.add(key);
      }
      expect(listed, unorderedEquals(['a', 'b', 'c']));

      await js.deleteKeyValue('e2ekv3');
    });

    test('history', () async {
      final kv = await js.createKeyValue(KeyValueConfig(
        bucket: 'e2ekv4',
        history: 10,
        storage: StorageType.memory,
      ));

      await kv.putString('h', 'v1');
      await kv.putString('h', 'v2');
      await kv.putString('h', 'v3');

      final hist = await kv.history('h');
      expect(hist.length, 3);
      expect(hist.map((e) => e.stringValue).toList(), ['v1', 'v2', 'v3']);

      await js.deleteKeyValue('e2ekv4');
    });

    test('watch', () async {
      final kv = await js.createKeyValue(KeyValueConfig(
        bucket: 'e2ekv5',
        storage: StorageType.memory,
      ));

      await kv.putString('w', 'initial');

      final watcher = await kv.watch('w');
      final entries = <KeyValueEntry>[];
      final initDone = Completer<void>();
      final updated = Completer<void>();

      // Single listener for the entire test (stream is single-subscription)
      final sub = watcher.stream.listen((entry) {
        if (entry == null) {
          if (!initDone.isCompleted) initDone.complete();
        } else {
          entries.add(entry);
          if (entry.stringValue == 'updated' && !updated.isCompleted) {
            updated.complete();
          }
        }
      });

      await initDone.future.timeout(Duration(seconds: 5));

      // Initial value delivered
      expect(entries.length, 1);
      expect(entries.first.stringValue, 'initial');

      // Put a new value and wait for it
      await kv.putString('w', 'updated');
      await updated.future.timeout(Duration(seconds: 5));

      expect(entries.last.stringValue, 'updated');

      await sub.cancel();
      await watcher.stop();

      await js.deleteKeyValue('e2ekv5');
    });

    test('watchAll', () async {
      final kv = await js.createKeyValue(KeyValueConfig(
        bucket: 'e2ekv6',
        storage: StorageType.memory,
      ));

      await kv.putString('x', '1');
      await kv.putString('y', '2');

      final watcher = await kv.watchAll();
      final entries = <KeyValueEntry>[];
      final initDone = Completer<void>();

      watcher.stream.listen((entry) {
        if (entry == null) {
          if (!initDone.isCompleted) initDone.complete();
        } else {
          entries.add(entry);
        }
      });

      await initDone.future.timeout(Duration(seconds: 5));
      expect(entries.length, 2);
      await watcher.stop();

      await js.deleteKeyValue('e2ekv6');
    });
  });

  // ---------------------------------------------------------------------------
  // ObjectStore
  // ---------------------------------------------------------------------------
  group('ObjectStore', () {
    late Client client;
    late JetStream js;

    setUp(() async {
      client = Client(
        options: ClientOptions(
          servers: [container.url],
          noRandomize: true,
        ),
      );
      await client.connect();
      js = JetStream(client);
    });

    tearDown(() => client.close());

    test('createObjectStore, putString, getBytes', () async {
      final store = await js.createObjectStore(ObjectStoreConfig(
        bucket: 'e2eobj1',
        storage: StorageType.memory,
      ));

      final info = await store.putString('greeting', 'hello world');
      expect(info.size, greaterThan(0));
      expect(info.meta.name, 'greeting');

      final data = await store.getBytes('greeting');
      expect(data, isNotNull);
      expect(utf8.decode(data!), 'hello world');

      await js.deleteObjectStore('e2eobj1');
    });

    test('putBytes and getStream with digest verification', () async {
      final store = await js.createObjectStore(ObjectStoreConfig(
        bucket: 'e2eobj2',
        storage: StorageType.memory,
      ));

      final payload = Uint8List.fromList(List.generate(256, (i) => i % 256));
      await store.putBytes('binary', payload);

      final stream = await store.getStream('binary');
      expect(stream, isNotNull);

      final buffer = BytesBuilder();
      await for (var chunk in stream!) {
        buffer.add(chunk);
      }
      expect(buffer.toBytes(), payload);

      await js.deleteObjectStore('e2eobj2');
    });

    test('getInfo', () async {
      final store = await js.createObjectStore(ObjectStoreConfig(
        bucket: 'e2eobj3',
        storage: StorageType.memory,
      ));

      await store.putString('infotest', 'data');
      final info = await store.getInfo('infotest');
      expect(info, isNotNull);
      expect(info!.meta.name, 'infotest');
      expect(info.size, greaterThan(0));
      expect(info.digest, isNotEmpty);

      await js.deleteObjectStore('e2eobj3');
    });

    test('delete object', () async {
      final store = await js.createObjectStore(ObjectStoreConfig(
        bucket: 'e2eobj4',
        storage: StorageType.memory,
      ));

      await store.putString('todelete', 'bye');
      await store.delete('todelete');

      final info = await store.getInfo('todelete');
      expect(info, isNull);

      final data = await store.getBytes('todelete');
      expect(data, isNull);

      await js.deleteObjectStore('e2eobj4');
    });

    test('list objects', () async {
      final store = await js.createObjectStore(ObjectStoreConfig(
        bucket: 'e2eobj5',
        storage: StorageType.memory,
      ));

      await store.putString('obj1', 'data1');
      await store.putString('obj2', 'data2');

      final objs = await store.list();
      expect(objs.length, 2);
      expect(objs.map((o) => o.meta.name), unorderedEquals(['obj1', 'obj2']));

      await js.deleteObjectStore('e2eobj5');
    });

    test('seal', () async {
      final store = await js.createObjectStore(ObjectStoreConfig(
        bucket: 'e2eobj6',
        storage: StorageType.memory,
      ));

      await store.putString('sealed', 'value');
      await store.seal();

      // Verify the stream is sealed via stream info
      final info = await js.streamInfo('OBJ_e2eobj6');
      expect(info.config.sealed, isTrue);

      await js.deleteObjectStore('e2eobj6');
    });

    test('watch', () async {
      final store = await js.createObjectStore(ObjectStoreConfig(
        bucket: 'e2eobj7',
        storage: StorageType.memory,
      ));

      await store.putString('watched', 'v1');

      final watcher = await store.watch();
      final infos = <ObjectInfo>[];
      final initDone = Completer<void>();

      watcher.stream.listen((info) {
        if (info == null) {
          if (!initDone.isCompleted) initDone.complete();
        } else {
          infos.add(info);
        }
      });

      await initDone.future.timeout(Duration(seconds: 5));
      expect(infos.length, 1);
      expect(infos.first.meta.name, 'watched');
      await watcher.stop();

      await js.deleteObjectStore('e2eobj7');
    });
  });

  // ---------------------------------------------------------------------------
  // Microservices
  // ---------------------------------------------------------------------------
  group('Microservices', () {
    late Client client;

    setUp(() async {
      client = Client(
        options: ClientOptions(
          servers: [container.url],
          noRandomize: true,
        ),
      );
      await client.connect();
    });

    tearDown(() => client.close());

    test('addService, endpoint handling, PING/INFO/STATS', () async {
      final svc = await addService(
        client,
        ServiceConfig(
          name: 'e2e-svc',
          version: '1.0.0',
          description: 'E2E test service',
          endpoint: EndpointConfig(
            subject: 'svc.echo',
            handler: (req) {
              req.respond(req.data);
            },
          ),
        ),
      );

      expect(svc.stopped, isFalse);

      // Test endpoint
      final reply = await client.requestString('svc.echo', 'ping',
          timeout: Duration(seconds: 5));
      expect(reply.stringData, 'ping');

      // Test PING verb
      final pingReply = await client.requestString(
        '\$SRV.PING.e2e-svc',
        '',
        timeout: Duration(seconds: 5),
      );
      final pingData = jsonDecode(pingReply.stringData);
      expect(pingData['name'], 'e2e-svc');
      expect(pingData['version'], '1.0.0');

      // Test INFO verb
      final infoReply = await client.requestString(
        '\$SRV.INFO.e2e-svc',
        '',
        timeout: Duration(seconds: 5),
      );
      final infoData = jsonDecode(infoReply.stringData);
      expect(infoData['name'], 'e2e-svc');
      expect(infoData['description'], 'E2E test service');
      expect(infoData['endpoints'], isList);
      expect(infoData['endpoints'].length, 1);

      // Test STATS verb
      final statsReply = await client.requestString(
        '\$SRV.STATS.e2e-svc',
        '',
        timeout: Duration(seconds: 5),
      );
      final statsData = jsonDecode(statsReply.stringData);
      expect(statsData['name'], 'e2e-svc');
      expect(statsData['endpoints'], isList);
      expect(statsData['endpoints'][0]['num_requests'], greaterThanOrEqualTo(1));

      await svc.stop();
      expect(svc.stopped, isTrue);
    });

    test('groups', () async {
      final svc = await addService(
        client,
        ServiceConfig(
          name: 'e2e-groups',
          version: '1.0.0',
        ),
      );

      final grp = svc.addGroup('api');
      await grp.addEndpoint('health', (req) {
        req.respond(Uint8List.fromList(utf8.encode('ok')));
      });

      final reply = await client.requestString('api.health', '',
          timeout: Duration(seconds: 5));
      expect(reply.stringData, 'ok');

      await svc.stop();
    });
  });

  // ---------------------------------------------------------------------------
  // AccountInfo
  // ---------------------------------------------------------------------------
  group('AccountInfo', () {
    test('accountInfo returns valid data with JetStream', () async {
      final client = Client(
        options: ClientOptions(
          servers: [container.url],
          noRandomize: true,
        ),
      );
      await client.connect();

      try {
        final js = JetStream(client);
        final acct = await js.accountInfo();
        expect(acct.limits, isNotNull);
        // JetStream-enabled server should report limits
        expect(acct.limits.maxStreams, isNot(0));
      } finally {
        client.close();
      }
    });
  });
}
