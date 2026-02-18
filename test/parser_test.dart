import 'dart:convert';
import 'dart:typed_data';

import 'package:nats/src/common.dart';
import 'package:nats/src/parser.dart';
import 'package:test/test.dart';

class TestListener implements ParserListener {
  final List<Msg> messages = [];
  int pings = 0;
  int pongs = 0;
  int oks = 0;
  String? lastError;

  @override
  void onError(String error) {
    lastError = error;
  }

  @override
  void onInfo(Map<String, dynamic> info) {}

  @override
  void onMessage(MsgArg arg, Uint8List data) {
    messages.add(Msg(
      subject: String.fromCharCodes(arg.subject!),
      reply: arg.reply != null ? String.fromCharCodes(arg.reply!) : null,
      data: data,
    ));
  }

  @override
  void onOK() {
    oks++;
  }

  @override
  void onPing() {
    pings++;
  }

  @override
  void onPong() {
    pongs++;
  }
}

void main() {
  group('Parser Tests', () {
    late TestListener listener;
    late Parser parser;

    setUp(() {
      listener = TestListener();
      parser = Parser(listener);
    });

    test('Parse Simple MSG', () {
      var frame = 'MSG foo 1 5\r\nhello\r\n';
      parser.parse(Uint8List.fromList(utf8.encode(frame)));

      expect(listener.messages.length, 1);
      expect(listener.messages[0].subject, 'foo');
      expect(listener.messages[0].stringData, 'hello');
    });

    test('Parse MSG with Reply', () {
      var frame = 'MSG foo 1 bar 5\r\nhello\r\n';
      parser.parse(Uint8List.fromList(utf8.encode(frame)));

      expect(listener.messages.length, 1);
      expect(listener.messages[0].subject, 'foo');
      expect(listener.messages[0].reply, 'bar');
      expect(listener.messages[0].stringData, 'hello');
    });

    test('Parse Split Buffer (Split in Header)', () {
      var part1 = 'MSG foo 1';
      var part2 = ' 5\r\nhello\r\n';

      parser.parse(Uint8List.fromList(utf8.encode(part1)));
      expect(listener.messages.length, 0);

      parser.parse(Uint8List.fromList(utf8.encode(part2)));
      expect(listener.messages.length, 1);
      expect(listener.messages[0].subject, 'foo');
      expect(listener.messages[0].stringData, 'hello');
    });

    test('Parse Split Buffer (Split in Payload)', () {
      var part1 = 'MSG foo 1 5\r\nhel';
      var part2 = 'lo\r\n';

      parser.parse(Uint8List.fromList(utf8.encode(part1)));
      expect(listener.messages.length, 0);

      parser.parse(Uint8List.fromList(utf8.encode(part2)));
      expect(listener.messages.length, 1);
      expect(listener.messages[0].subject, 'foo');
      expect(listener.messages[0].stringData, 'hello');
    });

    test('Parse PING PONG OK', () {
      var frames = 'PING\r\nPONG\r\n+OK\r\n';
      parser.parse(Uint8List.fromList(utf8.encode(frames)));

      expect(listener.pings, 1);
      expect(listener.pongs, 1);
      expect(listener.oks, 1);
    });
  });
}
