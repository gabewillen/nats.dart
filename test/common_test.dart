import 'dart:convert';
import 'dart:typed_data';

import 'package:nats/src/common.dart';
import 'package:test/test.dart';

void main() {
  group('Common Tests', () {
    test('Msg creation and stringData', () {
      var data = Uint8List.fromList(utf8.encode('hello world'));
      var msg = Msg(subject: 'foo', data: data);

      expect(msg.subject, 'foo');
      expect(msg.reply, isNull);
      expect(msg.data, data);
      expect(msg.stringData, 'hello world');
    });

    test('Msg with Reply', () {
      var data = Uint8List.fromList(utf8.encode('reply me'));
      var msg = Msg(subject: 'foo', reply: 'bar', data: data);

      expect(msg.subject, 'foo');
      expect(msg.reply, 'bar');
      expect(msg.stringData, 'reply me');
    });

    test('Msg Headers (placeholder for future)', () {
      var data = Uint8List(0);
      var headers = {
        'key': ['value']
      };
      var msg = Msg(subject: 'foo', data: data, headers: headers);

      expect(msg.headers, isNotNull);
      expect(msg.headers!['key'], contains('value'));
    });
  });
}
