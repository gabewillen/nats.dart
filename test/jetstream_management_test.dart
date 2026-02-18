import 'dart:convert';
import 'dart:typed_data';

import 'package:nats/nats.dart';
import 'package:test/test.dart';

import 'mock/mock_client.dart';

Map<String, dynamic> _fakeStreamState() => {
      'messages': 0,
      'bytes': 0,
      'first_seq': 0,
      'first_ts': DateTime.now().toIso8601String(),
      'last_seq': 0,
      'last_ts': DateTime.now().toIso8601String(),
      'consumer_count': 0,
    };

Msg _jsonMsg(Map<String, dynamic> json) => Msg(
    subject: 'reply',
    data: Uint8List.fromList(utf8.encode(jsonEncode(json))));

void main() {
  group('StreamManager Tests', () {
    late MockClient mockClient;
    late JetStream js;

    setUp(() {
      mockClient = MockClient();
      js = JetStream(mockClient);
    });

    test('addStream sends correct request and parses response', () async {
      var config = StreamConfig(name: 'TEST_STREAM', subjects: ['foo.>']);

      mockClient.requestHandler = (subject, data, {headers}) async {
        expect(subject, '\$JS.API.STREAM.CREATE.TEST_STREAM');
        var payload = jsonDecode(utf8.decode(data));
        expect(payload['name'], 'TEST_STREAM');
        expect(payload['subjects'], ['foo.>']);

        return _jsonMsg({
          'config': payload,
          'created': DateTime.now().toIso8601String(),
          'state': _fakeStreamState(),
        });
      };

      var info = await js.addStream(config);
      expect(info.config.name, 'TEST_STREAM');
      expect(info.config.subjects, contains('foo.>'));
    });

    test('updateStream', () async {
      var config = StreamConfig(name: 'TEST_STREAM', subjects: ['bar.>']);
      mockClient.requestHandler = (subject, data, {headers}) async {
        expect(subject, '\$JS.API.STREAM.UPDATE.TEST_STREAM');
        var payload = jsonDecode(utf8.decode(data));
        expect(payload['subjects'], ['bar.>']);

        return _jsonMsg({
          'config': payload,
          'created': DateTime.now().toIso8601String(),
          'state': _fakeStreamState(),
        });
      };

      var info = await js.updateStream(config);
      expect(info.config.subjects, contains('bar.>'));
    });

    test('deleteStream', () async {
      mockClient.requestHandler = (subject, data, {headers}) async {
        expect(subject, '\$JS.API.STREAM.DELETE.TEST_STREAM');
        return _jsonMsg({'success': true});
      };

      var success = await js.deleteStream('TEST_STREAM');
      expect(success, isTrue);
    });

    test('streamInfo', () async {
      mockClient.requestHandler = (subject, data, {headers}) async {
        expect(subject, '\$JS.API.STREAM.INFO.TEST_STREAM');
        return _jsonMsg({
          'config': {'name': 'TEST_STREAM'},
          'created': DateTime.now().toIso8601String(),
          'state': {
            'messages': 10,
            'bytes': 1024,
            'first_seq': 1,
            'first_ts': DateTime.now().toIso8601String(),
            'last_seq': 10,
            'last_ts': DateTime.now().toIso8601String(),
            'consumer_count': 1,
          }
        });
      };

      var info = await js.streamInfo('TEST_STREAM');
      expect(info.state.messages, 10);
    });

    test('Handles API Error', () async {
      mockClient.requestHandler = (subject, data, {headers}) async {
        return _jsonMsg({
          'error': {'code': 404, 'description': 'stream not found'}
        });
      };

      expect(() => js.streamInfo('MISSING'), throwsException);
    });

    test('createOrUpdateStream sends CREATE subject', () async {
      var config =
          StreamConfig(name: 'UPSERT_STREAM', subjects: ['upsert.>']);

      mockClient.requestHandler = (subject, data, {headers}) async {
        expect(subject, '\$JS.API.STREAM.CREATE.UPSERT_STREAM');
        var payload = jsonDecode(utf8.decode(data));
        expect(payload['name'], 'UPSERT_STREAM');

        return _jsonMsg({
          'config': payload,
          'created': DateTime.now().toIso8601String(),
          'state': _fakeStreamState(),
        });
      };

      var info = await js.createOrUpdateStream(config);
      expect(info.config.name, 'UPSERT_STREAM');
    });

    test('listStreams paginates and returns all streams', () async {
      int callCount = 0;

      mockClient.requestHandler = (subject, data, {headers}) async {
        expect(subject, '\$JS.API.STREAM.LIST');
        var req = jsonDecode(utf8.decode(data));
        callCount++;

        if (req['offset'] == 0) {
          return _jsonMsg({
            'total': 3,
            'offset': 0,
            'limit': 2,
            'streams': [
              {
                'config': {'name': 'S1'},
                'created': DateTime.now().toIso8601String(),
                'state': _fakeStreamState(),
              },
              {
                'config': {'name': 'S2'},
                'created': DateTime.now().toIso8601String(),
                'state': _fakeStreamState(),
              },
            ]
          });
        } else {
          return _jsonMsg({
            'total': 3,
            'offset': 2,
            'limit': 2,
            'streams': [
              {
                'config': {'name': 'S3'},
                'created': DateTime.now().toIso8601String(),
                'state': _fakeStreamState(),
              },
            ]
          });
        }
      };

      var streams = await js.listStreams();
      expect(streams.length, 3);
      expect(streams[0].config.name, 'S1');
      expect(streams[1].config.name, 'S2');
      expect(streams[2].config.name, 'S3');
      expect(callCount, 2);
    });

    test('listStreams with subject filter', () async {
      mockClient.requestHandler = (subject, data, {headers}) async {
        var req = jsonDecode(utf8.decode(data));
        expect(req['subject'], 'foo.>');

        return _jsonMsg({
          'total': 1,
          'offset': 0,
          'limit': 256,
          'streams': [
            {
              'config': {'name': 'FOO'},
              'created': DateTime.now().toIso8601String(),
              'state': _fakeStreamState(),
            },
          ]
        });
      };

      var streams = await js.listStreams(subject: 'foo.>');
      expect(streams.length, 1);
      expect(streams[0].config.name, 'FOO');
    });

    test('streamNames paginates', () async {
      int callCount = 0;

      mockClient.requestHandler = (subject, data, {headers}) async {
        expect(subject, '\$JS.API.STREAM.NAMES');
        callCount++;
        var req = jsonDecode(utf8.decode(data));

        if (req['offset'] == 0) {
          return _jsonMsg({
            'total': 3,
            'offset': 0,
            'limit': 2,
            'streams': ['S1', 'S2'],
          });
        } else {
          return _jsonMsg({
            'total': 3,
            'offset': 2,
            'limit': 2,
            'streams': ['S3'],
          });
        }
      };

      var names = await js.streamNames();
      expect(names, ['S1', 'S2', 'S3']);
      expect(callCount, 2);
    });

    test('streamNames with subject filter', () async {
      mockClient.requestHandler = (subject, data, {headers}) async {
        var req = jsonDecode(utf8.decode(data));
        expect(req['subject'], 'bar.>');

        return _jsonMsg({
          'total': 1,
          'offset': 0,
          'limit': 256,
          'streams': ['BAR'],
        });
      };

      var names = await js.streamNames(subject: 'bar.>');
      expect(names, ['BAR']);
    });

    test('streamNameBySubject returns first match', () async {
      mockClient.requestHandler = (subject, data, {headers}) async {
        return _jsonMsg({
          'total': 1,
          'offset': 0,
          'limit': 256,
          'streams': ['MY_STREAM'],
        });
      };

      var name = await js.streamNameBySubject('foo.bar');
      expect(name, 'MY_STREAM');
    });

    test('streamNameBySubject throws when no stream found', () async {
      mockClient.requestHandler = (subject, data, {headers}) async {
        return _jsonMsg({
          'total': 0,
          'offset': 0,
          'limit': 256,
        });
      };

      expect(
          () => js.streamNameBySubject('no.match'),
          throwsA(isA<JetStreamApiError>()
              .having((e) => e.code, 'code', 404)));
    });

    test('createOrUpdateConsumer with name and filterSubject', () async {
      mockClient.requestHandler = (subject, data, {headers}) async {
        expect(subject,
            '\$JS.API.CONSUMER.CREATE.TEST_STREAM.my-consumer.events.>');
        var payload = jsonDecode(utf8.decode(data));
        expect(payload['stream_name'], 'TEST_STREAM');
        expect(payload['action'], '');
        expect(payload['config']['name'], 'my-consumer');
        expect(payload['config']['filter_subject'], 'events.>');

        return _jsonMsg({
          'stream_name': 'TEST_STREAM',
          'name': 'my-consumer',
          'config': payload['config'],
          'created': DateTime.now().toIso8601String(),
          'ts': DateTime.now().toIso8601String(),
        });
      };

      var config = ConsumerConfig(
        name: 'my-consumer',
        filterSubject: 'events.>',
      );

      var info = await js.createOrUpdateConsumer('TEST_STREAM', config);
      expect(info.name, 'my-consumer');
    });

    test('createOrUpdateConsumer with durable only', () async {
      mockClient.requestHandler = (subject, data, {headers}) async {
        expect(subject,
            '\$JS.API.CONSUMER.CREATE.TEST_STREAM.my-durable');
        var payload = jsonDecode(utf8.decode(data));
        expect(payload['action'], '');

        return _jsonMsg({
          'stream_name': 'TEST_STREAM',
          'name': 'my-durable',
          'config': payload['config'],
          'created': DateTime.now().toIso8601String(),
          'ts': DateTime.now().toIso8601String(),
        });
      };

      var config = ConsumerConfig(durable: 'my-durable');
      var info = await js.createOrUpdateConsumer('TEST_STREAM', config);
      expect(info.name, 'my-durable');
    });

    test('pauseConsumer sends pause_until', () async {
      var pauseTime = DateTime.utc(2026, 6, 1, 12, 0, 0);

      mockClient.requestHandler = (subject, data, {headers}) async {
        expect(subject,
            '\$JS.API.CONSUMER.PAUSE.TEST_STREAM.my-consumer');
        var payload = jsonDecode(utf8.decode(data));
        expect(payload['pause_until'], isNotNull);

        return _jsonMsg({
          'paused': true,
          'pause_until': '2026-06-01T12:00:00Z',
          'pause_remaining': 3600000000000, // 1h in nanoseconds
        });
      };

      var resp =
          await js.pauseConsumer('TEST_STREAM', 'my-consumer', pauseTime);
      expect(resp.paused, isTrue);
      expect(resp.pauseUntil, DateTime.utc(2026, 6, 1, 12, 0, 0));
      expect(resp.pauseRemaining, Duration(hours: 1));
    });

    test('resumeConsumer sends empty body', () async {
      mockClient.requestHandler = (subject, data, {headers}) async {
        expect(subject,
            '\$JS.API.CONSUMER.PAUSE.TEST_STREAM.my-consumer');
        var payload = jsonDecode(utf8.decode(data));
        expect(payload, isEmpty);

        return _jsonMsg({
          'paused': false,
        });
      };

      var resp = await js.resumeConsumer('TEST_STREAM', 'my-consumer');
      expect(resp.paused, isFalse);
    });

    test('accountInfo returns account details', () async {
      mockClient.requestHandler = (subject, data, {headers}) async {
        expect(subject, '\$JS.API.INFO');

        return _jsonMsg({
          'memory': 4096,
          'storage': 8192,
          'streams': 3,
          'consumers': 7,
          'domain': 'hub',
          'api': {'total': 150, 'errors': 1},
          'limits': {
            'max_memory': 1073741824,
            'max_storage': 10737418240,
            'max_streams': 50,
            'max_consumers': 500,
            'max_ack_pending': 65536,
            'max_bytes_required': false,
          },
        });
      };

      var info = await js.accountInfo();
      expect(info.memory, 4096);
      expect(info.storage, 8192);
      expect(info.streams, 3);
      expect(info.consumers, 7);
      expect(info.domain, 'hub');
      expect(info.api.total, 150);
      expect(info.api.errors, 1);
      expect(info.limits.maxMemory, 1073741824);
      expect(info.limits.maxStreams, 50);
    });
  });
}
