import 'dart:convert';
import 'dart:typed_data';

import '../common.dart';

class SequencePair {
  final int stream;
  final int consumer;
  SequencePair(this.stream, this.consumer);
}

class JSMetadata {
  final String stream;
  final String consumer;
  final int delivered;
  final int streamSeq;
  final int consumerSeq;
  final int timestamp;
  final int pending;

  JSMetadata(
      {required this.stream,
      required this.consumer,
      required this.delivered,
      required this.streamSeq,
      required this.consumerSeq,
      required this.timestamp,
      required this.pending});

  SequencePair get sequence => SequencePair(streamSeq, consumerSeq);
}

extension JSMsg on Msg {
  JSMetadata get metadata {
    // Parse from reply subject.
    // v1 (9 tokens):
    //   $JS.ACK.<stream>.<consumer>.<delivered>.<sseq>.<dseq>.<ts>.<pending>
    // v2 (11+ tokens, with domain/account hash):
    //   $JS.ACK.<domain>.<account>.<stream>.<consumer>.<delivered>.<sseq>.<dseq>.<ts>.<pending>
    //
    // The trailing 5 tokens are always numeric:
    //   delivered, sseq, dseq, ts, pending
    // Stream and consumer are the 2 tokens immediately before those.

    if (reply == null || reply!.isEmpty) {
      throw Exception("Not a JetStream message");
    }

    if (!reply!.startsWith('\$JS.ACK.')) {
      throw Exception("Not a JetStream message (invalid prefix)");
    }

    var parts = reply!.split('.');
    if (parts.length < 9) {
      throw Exception("Invalid JetStream ACK subject");
    }

    try {
      int pLen = parts.length;

      // Trailing numeric tokens (counted from end):
      // pLen-1: pending
      // pLen-2: timestamp
      // pLen-3: dSeq (consumer seq)
      // pLen-4: sSeq (stream seq)
      // pLen-5: delivered count
      int pendingVal = int.parse(parts[pLen - 1]);
      int ts = int.parse(parts[pLen - 2]);
      int dSeq = int.parse(parts[pLen - 3]);
      int sSeq = int.parse(parts[pLen - 4]);
      int delivered = int.parse(parts[pLen - 5]);

      // Stream and consumer are the two tokens before the numeric tail.
      String consumer = parts[pLen - 6];
      String stream = parts[pLen - 7];

      return JSMetadata(
          stream: stream,
          consumer: consumer,
          delivered: delivered,
          streamSeq: sSeq,
          consumerSeq: dSeq,
          timestamp: ts,
          pending: pendingVal);
    } catch (e) {
      throw Exception("Failed to parse JetStream metadata: $e");
    }
  }

  // Acknowledge a message
  Future<void> ack() async {
    if (reply == null || client == null) return;
    client!.publish(reply!, Uint8List.fromList(utf8.encode('+ACK')));
  }

  // Acknowledge a message and wait for server reply
  Future<void> doubleAck({Duration? timeout}) async {
    if (reply == null || client == null) return;
    await client!.request(reply!, Uint8List.fromList(utf8.encode('+ACK')),
        timeout: timeout);
  }

  // Negative Acknowledge
  Future<void> nak() async {
    if (reply == null || client == null) return;
    client!.publish(reply!, Uint8List.fromList(utf8.encode('-NAK')));
  }

  // In Progress
  Future<void> inProgress() async {
    if (reply == null || client == null) return;
    client!.publish(reply!, Uint8List.fromList(utf8.encode('+WPI')));
  }

  // Negative Acknowledge with delay
  Future<void> nakWithDelay(Duration delay) async {
    if (reply == null || client == null) return;
    var nanos = delay.inMicroseconds * 1000;
    client!.publish(
        reply!, Uint8List.fromList(utf8.encode('-NAK {"delay":$nanos}')));
  }

  // Terminate
  Future<void> term() async {
    if (reply == null || client == null) return;
    client!.publish(reply!, Uint8List.fromList(utf8.encode('+TERM')));
  }

  // Terminate with reason
  Future<void> termWithReason(String reason) async {
    if (reply == null || client == null) return;
    client!.publish(reply!, Uint8List.fromList(utf8.encode('+TERM $reason')));
  }
}
