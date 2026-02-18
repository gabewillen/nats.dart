import 'dart:convert';
import 'dart:typed_data';

import 'package:nats/nats.dart';
import 'package:test/test.dart';

import 'mock/mock_client.dart';

void main() {
  group('JSMsg ack extensions', () {
    late MockClient mockClient;

    setUp(() {
      mockClient = MockClient();
    });

    Msg _makeJSMsg({required String reply}) {
      return Msg(
        subject: 'test.subject',
        reply: reply,
        data: Uint8List.fromList(utf8.encode('payload')),
        client: mockClient,
      );
    }

    test('ack sends +ACK', () {
      var msg = _makeJSMsg(
          reply:
              '\$JS.ACK.stream.consumer.1.1.1.${DateTime.now().microsecondsSinceEpoch * 1000}.5');
      msg.ack();

      expect(mockClient.published.length, 1);
      expect(utf8.decode(mockClient.published[0].data), '+ACK');
      expect(mockClient.published[0].subject, msg.reply);
    });

    test('nak sends -NAK', () {
      var msg = _makeJSMsg(
          reply:
              '\$JS.ACK.stream.consumer.1.1.1.${DateTime.now().microsecondsSinceEpoch * 1000}.5');
      msg.nak();

      expect(mockClient.published.length, 1);
      expect(utf8.decode(mockClient.published[0].data), '-NAK');
    });

    test('nakWithDelay sends -NAK with delay in nanoseconds', () {
      var msg = _makeJSMsg(
          reply:
              '\$JS.ACK.stream.consumer.1.1.1.${DateTime.now().microsecondsSinceEpoch * 1000}.5');
      msg.nakWithDelay(Duration(seconds: 5));

      expect(mockClient.published.length, 1);
      var body = utf8.decode(mockClient.published[0].data);
      expect(body, '-NAK {"delay":5000000000}');
    });

    test('nakWithDelay with millisecond precision', () {
      var msg = _makeJSMsg(
          reply:
              '\$JS.ACK.stream.consumer.1.1.1.${DateTime.now().microsecondsSinceEpoch * 1000}.5');
      msg.nakWithDelay(Duration(milliseconds: 500));

      var body = utf8.decode(mockClient.published[0].data);
      expect(body, '-NAK {"delay":500000000}');
    });

    test('inProgress sends +WPI', () {
      var msg = _makeJSMsg(
          reply:
              '\$JS.ACK.stream.consumer.1.1.1.${DateTime.now().microsecondsSinceEpoch * 1000}.5');
      msg.inProgress();

      expect(utf8.decode(mockClient.published[0].data), '+WPI');
    });

    test('term sends +TERM', () {
      var msg = _makeJSMsg(
          reply:
              '\$JS.ACK.stream.consumer.1.1.1.${DateTime.now().microsecondsSinceEpoch * 1000}.5');
      msg.term();

      expect(utf8.decode(mockClient.published[0].data), '+TERM');
    });

    test('termWithReason sends +TERM with reason', () {
      var msg = _makeJSMsg(
          reply:
              '\$JS.ACK.stream.consumer.1.1.1.${DateTime.now().microsecondsSinceEpoch * 1000}.5');
      msg.termWithReason('bad data format');

      expect(mockClient.published.length, 1);
      var body = utf8.decode(mockClient.published[0].data);
      expect(body, '+TERM bad data format');
    });

    test('ack does nothing without reply', () {
      var msg = Msg(
        subject: 'test.subject',
        data: Uint8List(0),
        client: mockClient,
      );
      msg.ack();

      expect(mockClient.published, isEmpty);
    });

    test('nakWithDelay does nothing without reply', () {
      var msg = Msg(
        subject: 'test.subject',
        data: Uint8List(0),
        client: mockClient,
      );
      msg.nakWithDelay(Duration(seconds: 1));

      expect(mockClient.published, isEmpty);
    });

    test('termWithReason does nothing without reply', () {
      var msg = Msg(
        subject: 'test.subject',
        data: Uint8List(0),
        client: mockClient,
      );
      msg.termWithReason('reason');

      expect(mockClient.published, isEmpty);
    });
  });

  group('JSMsg metadata', () {
    test('parses standard reply subject', () {
      var msg = Msg(
        subject: 'test',
        reply: '\$JS.ACK.mystream.myconsumer.1.42.7.1234567890.100',
        data: Uint8List(0),
      );

      var meta = msg.metadata;
      expect(meta.stream, 'mystream');
      expect(meta.consumer, 'myconsumer');
      expect(meta.streamSeq, 42);
      expect(meta.consumerSeq, 7);
      expect(meta.pending, 100);
    });
  });
}
