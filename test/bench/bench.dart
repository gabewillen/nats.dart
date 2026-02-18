import 'dart:async';
import 'dart:typed_data';

import 'package:nats/nats.dart';

Future<void> main(List<String> args) async {
  // Simple benchmark runner
  // Usage: dart test/bench/bench.dart [count] [size]

  int count = 100000;
  int size = 128;

  if (args.isNotEmpty) count = int.parse(args[0]);
  if (args.length > 1) size = int.parse(args[1]);

  print('Running NATS Dart Benchmark: $count msgs, $size bytes');

  final client = Client(
      options: ClientOptions(
    servers: ['nats://127.0.0.1:4222'],
    pingInterval: Duration(seconds: 20), // Reduce ping noise
  ));

  try {
    await client.connect();
    print('Connected to ${client.status}');

    await runPubSub(client, count, size);
    await runReqRep(client, count, size);
  } catch (e) {
    print('Benchmark failed: $e');
    print('Ensure nats-server is running on port 4222');
  } finally {
    client.close();
  }
}

Future<void> runPubSub(Client client, int count, int size) async {
  final sub = client.subscribe('bench.pubsub');
  final completer = Completer<void>();
  int received = 0;

  final stopwatch = Stopwatch();

  sub.listen((msg) {
    received++;
    if (received >= count) {
      stopwatch.stop();
      completer.complete();
    }
  });

  final payload = Uint8List(size);

  print('Starting Pub/Sub Benchmark...');
  stopwatch.start();

  for (int i = 0; i < count; i++) {
    client.publish('bench.pubsub', payload);
  }

  await completer.future;

  double elapsed = stopwatch.elapsedMilliseconds / 1000.0;
  double msgsPerSec = count / elapsed;
  double bytesPerSec = (count * size) / elapsed / (1024 * 1024);

  print(
      'Pub/Sub: ${msgsPerSec.toStringAsFixed(2)} msgs/sec, ${bytesPerSec.toStringAsFixed(2)} MB/sec');
}

Future<void> runReqRep(Client client, int count, int size) async {
  // Setup responder
  final sub = client.subscribe('bench.reqrep');
  sub.listen((msg) {
    if (msg.reply != null) {
      client.publish(msg.reply!, msg.data);
    }
  });

  final payload = Uint8List(size);
  final stopwatch = Stopwatch();

  print('Starting Req/Rep Benchmark...');
  stopwatch.start();

  for (int i = 0; i < count; i++) {
    await client.request('bench.reqrep', payload);
  }

  stopwatch.stop();

  double elapsed = stopwatch.elapsedMilliseconds / 1000.0;
  double msgsPerSec = count / elapsed;

  print('Req/Rep: ${msgsPerSec.toStringAsFixed(2)} req/sec');
}
