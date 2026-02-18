import 'dart:convert';
import 'dart:typed_data';

import 'package:nats/nats.dart';
import 'package:test/test.dart';

import 'mock/mock_client.dart';

void main() {
  group('ObjectStore Features', () {
    late MockClient mockClient;
    late JetStream js;
    late ObjectStore os;

    setUp(() {
      mockClient = MockClient();
      js = JetStream(mockClient);
      os = ObjectStore(js, 'TEST', 'OBJ_TEST');
    });

    test('putString publishes meta and chunks', () async {
      mockClient.requestHandler = (subject, data, {headers}) async {
        // Mock PubAck for any publish (which is a request in JS)
        // JS Publish subjects usually don't start with $JS.API unless it's a request to API.
        // But js.publish() uses nc.request().

        // If subject starts with $O (chunk or meta), return PubAck
        if (subject.startsWith('\$O.')) {
          var ack = {'stream': 'OBJ_TEST', 'seq': 1, 'duplicate': false};
          return Msg(
              subject: 'reply',
              data: Uint8List.fromList(utf8.encode(jsonEncode(ack))));
        }

        return Msg(subject: 'reply', data: Uint8List(0));
      };

      var info = await os.putString('foo.txt', 'Hello World');

      expect(info.meta.name, 'foo.txt');
      expect(info.size, 11);

      // Check published messages
      // 1. Chunk (if any)
      // 2. Meta

      // We expect 2 messages: Chunk and Meta
      expect(mockClient.published.length, 2);

      // Verify Chunk
      expect(mockClient.published[0].subject, startsWith('\$O.TEST.C.'));
      // Verify Meta
      expect(mockClient.published[1].subject, startsWith('\$O.TEST.M.'));
    });

    test('delete purges stream and publishes meta', () async {
      bool purgeCalled = false;

      mockClient.requestHandler = (subject, data, {headers}) async {
        // Mock GetInfo (getLastMsg)
        if (subject.contains('STREAM.MSG.GET')) {
          var info = {
            'bucket': 'TEST',
            'nuid': '123',
            'size': 100,
            'mtime': DateTime.now().toIso8601String(),
            'chunks': 1,
            'digest': 'sha=...',
            'deleted': false,
            'name': 'foo.txt'
          };
          var resp = {
            'type': 'io.nats.jetstream.api.v1.stream_msg_response',
            'message': {
              'subject': '\$O.TEST.M.foo',
              'seq': 1,
              'data': base64Encode(utf8.encode(jsonEncode(info))),
              'time': DateTime.now().toIso8601String(),
            }
          };
          return Msg(
              subject: subject,
              data: Uint8List.fromList(utf8.encode(jsonEncode(resp))));
        }

        // Mock Purge Stream
        if (subject.contains('STREAM.PURGE')) {
          print('Purge Handler Triggered!');
          purgeCalled = true;
          var resp = {'success': true, 'purged': 1};
          return Msg(
              subject: subject,
              data: Uint8List.fromList(utf8.encode(jsonEncode(resp))));
        }

        return Msg(subject: 'reply', data: Uint8List(0));
      };

      await os.delete('foo.txt');

      expect(purgeCalled, isTrue);

      // Check meta publish
      var metaMsg = mockClient.published
          .where((m) => m.subject.startsWith('\$O.TEST.M.'))
          .last;
      expect(metaMsg, isNotNull);

      var payload = jsonDecode(utf8.decode(metaMsg.data));
      expect(payload['deleted'], isTrue);

      // Check headers
      expect(metaMsg.headers?['Nats-Rollup']?.contains('sub'), isTrue);
    });
  });
}
