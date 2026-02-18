import 'dart:typed_data';

import 'package:nats/src/types.dart';
import 'package:nats/src/constants.dart';
import 'package:nats/src/jetstream/types.dart';
import 'package:test/test.dart';

void main() {
  group('Types Tests', () {
    test('ClientOptions Defaults', () {
      var options = ClientOptions();
      expect(options.servers, [defaultUrl]);
      expect(options.noRandomize, false);
      expect(options.verbose, false);
      expect(options.pedantic, false);
      expect(options.allowReconnect, true);
      expect(options.maxReconnect, defaultMaxReconnect);
      expect(
          options.reconnectWait, const Duration(seconds: defaultReconnectWait));
      expect(
          options.pingInterval, const Duration(minutes: defaultPingInterval));
      expect(options.maxPingsOut, defaultMaxPingsOut);
      expect(options.secure, false);
    });

    test('ClientOptions new fields default to null', () {
      var options = ClientOptions();
      expect(options.userCredentialBytes, isNull);
      expect(options.clientCertFile, isNull);
      expect(options.clientKeyFile, isNull);
    });

    test('ClientOptions accepts userCredentialBytes', () {
      var creds = Uint8List.fromList([1, 2, 3]);
      var options = ClientOptions(userCredentialBytes: creds);
      expect(options.userCredentialBytes, creds);
    });

    test('ClientOptions accepts clientCertFile and clientKeyFile', () {
      var options = ClientOptions(
        clientCertFile: '/path/to/cert.pem',
        clientKeyFile: '/path/to/key.pem',
      );
      expect(options.clientCertFile, '/path/to/cert.pem');
      expect(options.clientKeyFile, '/path/to/key.pem');
    });

    test('NatsError', () {
      var error = NatsError('test error');
      expect(error.toString(), 'NatsError: test error');
    });
  });

  group('ConsumerPauseResponse', () {
    test('fromJson parses all fields', () {
      var json = {
        'paused': true,
        'pause_until': '2026-03-01T00:00:00Z',
        'pause_remaining': 5000000000, // 5s in nanoseconds
      };

      var resp = ConsumerPauseResponse.fromJson(json);
      expect(resp.paused, isTrue);
      expect(resp.pauseUntil, DateTime.utc(2026, 3, 1));
      expect(resp.pauseRemaining, Duration(seconds: 5));
    });

    test('fromJson handles minimal response', () {
      var resp = ConsumerPauseResponse.fromJson({});
      expect(resp.paused, isFalse);
      expect(resp.pauseUntil, isNull);
      expect(resp.pauseRemaining, isNull);
    });

    test('fromJson handles resumed state', () {
      var json = {
        'paused': false,
      };

      var resp = ConsumerPauseResponse.fromJson(json);
      expect(resp.paused, isFalse);
      expect(resp.pauseUntil, isNull);
      expect(resp.pauseRemaining, isNull);
    });
  });

  group('AccountInfo', () {
    test('fromJson parses full response', () {
      var json = {
        'memory': 1024,
        'storage': 2048,
        'streams': 5,
        'consumers': 10,
        'domain': 'test-domain',
        'api': {
          'total': 100,
          'errors': 2,
        },
        'limits': {
          'max_memory': 1073741824,
          'max_storage': 10737418240,
          'max_streams': 100,
          'max_consumers': 1000,
          'max_ack_pending': 65536,
          'memory_max_stream_bytes': 0,
          'store_max_stream_bytes': 0,
          'max_bytes_required': true,
        },
      };

      var info = AccountInfo.fromJson(json);
      expect(info.memory, 1024);
      expect(info.storage, 2048);
      expect(info.streams, 5);
      expect(info.consumers, 10);
      expect(info.domain, 'test-domain');
      expect(info.api.total, 100);
      expect(info.api.errors, 2);
      expect(info.limits.maxMemory, 1073741824);
      expect(info.limits.maxStorage, 10737418240);
      expect(info.limits.maxStreams, 100);
      expect(info.limits.maxConsumers, 1000);
      expect(info.limits.maxAckPending, 65536);
      expect(info.limits.maxBytesRequired, isTrue);
    });

    test('fromJson handles empty/minimal response', () {
      var info = AccountInfo.fromJson({});
      expect(info.memory, 0);
      expect(info.storage, 0);
      expect(info.streams, 0);
      expect(info.consumers, 0);
      expect(info.domain, isNull);
      expect(info.api.total, 0);
      expect(info.api.errors, 0);
      expect(info.limits.maxMemory, 0);
      expect(info.limits.maxBytesRequired, isFalse);
    });

    test('fromJson without domain', () {
      var json = {
        'memory': 512,
        'storage': 1024,
        'streams': 2,
        'consumers': 4,
        'api': {'total': 50, 'errors': 0},
        'limits': {'max_streams': 10},
      };

      var info = AccountInfo.fromJson(json);
      expect(info.domain, isNull);
      expect(info.memory, 512);
      expect(info.limits.maxStreams, 10);
    });
  });

  group('AccountApiStats', () {
    test('fromJson', () {
      var stats = AccountApiStats.fromJson({'total': 42, 'errors': 3});
      expect(stats.total, 42);
      expect(stats.errors, 3);
    });

    test('defaults', () {
      var stats = AccountApiStats.fromJson({});
      expect(stats.total, 0);
      expect(stats.errors, 0);
    });

    test('fromJson with level and inflight', () {
      var stats = AccountApiStats.fromJson({
        'total': 100,
        'errors': 5,
        'level': 3,
        'inflight': 7,
      });
      expect(stats.total, 100);
      expect(stats.errors, 5);
      expect(stats.level, 3);
      expect(stats.inflight, 7);
    });

    test('level and inflight default to 0', () {
      var stats = AccountApiStats.fromJson({'total': 1, 'errors': 0});
      expect(stats.level, 0);
      expect(stats.inflight, 0);
    });
  });

  group('StreamConfig v2.11+ fields', () {
    test('toJson includes new fields when set', () {
      var config = StreamConfig(
        name: 'TEST',
        allowMsgTTL: true,
        subjectDeleteMarkerTTL: Duration(seconds: 30),
        discardNewPerSubject: true,
        allowMsgCounter: true,
        allowAtomicPublish: true,
        allowMsgSchedules: true,
      );
      var json = config.toJson();
      expect(json['allow_msg_ttl'], true);
      expect(json['subject_delete_marker_ttl'], 30000000000); // nanoseconds
      expect(json['discard_new_per_subject'], true);
      expect(json['allow_msg_counter'], true);
      expect(json['allow_atomic'], true);
      expect(json['allow_msg_schedules'], true);
    });

    test('toJson omits new fields when false/null', () {
      var config = StreamConfig(name: 'TEST');
      var json = config.toJson();
      expect(json.containsKey('allow_msg_ttl'), false);
      expect(json.containsKey('subject_delete_marker_ttl'), false);
      expect(json.containsKey('discard_new_per_subject'), false);
      expect(json.containsKey('allow_msg_counter'), false);
      expect(json.containsKey('allow_atomic'), false);
      expect(json.containsKey('allow_msg_schedules'), false);
    });

    test('fromJson round-trip', () {
      var config = StreamConfig(
        name: 'RT',
        allowMsgTTL: true,
        subjectDeleteMarkerTTL: Duration(seconds: 60),
        discardNewPerSubject: true,
        allowMsgCounter: true,
        allowAtomicPublish: true,
        allowMsgSchedules: true,
      );
      var json = config.toJson();
      var restored = StreamConfig.fromJson(json);
      expect(restored.allowMsgTTL, true);
      expect(restored.subjectDeleteMarkerTTL!.inSeconds, 60);
      expect(restored.discardNewPerSubject, true);
      expect(restored.allowMsgCounter, true);
      expect(restored.allowAtomicPublish, true);
      expect(restored.allowMsgSchedules, true);
    });

    test('fromJson defaults for missing fields', () {
      var config = StreamConfig.fromJson({'name': 'MINIMAL'});
      expect(config.allowMsgTTL, false);
      expect(config.subjectDeleteMarkerTTL, isNull);
      expect(config.discardNewPerSubject, false);
      expect(config.allowMsgCounter, false);
      expect(config.allowAtomicPublish, false);
      expect(config.allowMsgSchedules, false);
    });
  });

  group('StreamSource subjectTransforms', () {
    test('toJson serializes plural subjectTransforms', () {
      var source = StreamSource(
        name: 'src',
        subjectTransforms: [
          SubjectTransform(src: 'a.>', dest: 'b.>'),
          SubjectTransform(src: 'c.>', dest: 'd.>'),
        ],
      );
      var json = source.toJson();
      expect(json['subject_transforms'], isList);
      expect(json['subject_transforms'].length, 2);
      expect(json['subject_transforms'][0]['src'], 'a.>');
      expect(json['subject_transforms'][1]['dest'], 'd.>');
      // Must NOT have singular key
      expect(json.containsKey('subject_transform'), false);
    });

    test('fromJson parses plural subjectTransforms', () {
      var json = {
        'name': 'src',
        'subject_transforms': [
          {'src': 'x.>', 'dest': 'y.>'},
        ],
      };
      var source = StreamSource.fromJson(json);
      expect(source.subjectTransforms, isNotNull);
      expect(source.subjectTransforms!.length, 1);
      expect(source.subjectTransforms![0].src, 'x.>');
    });

    test('fromJson handles missing subjectTransforms', () {
      var source = StreamSource.fromJson({'name': 'bare'});
      expect(source.subjectTransforms, isNull);
    });
  });

  group('StreamState extended fields', () {
    test('fromJson parses all extended fields', () {
      var json = {
        'messages': 100,
        'bytes': 5000,
        'first_seq': 1,
        'first_ts': '2026-01-01T00:00:00Z',
        'last_seq': 100,
        'last_ts': '2026-02-01T00:00:00Z',
        'consumer_count': 3,
        'num_deleted': 5,
        'num_subjects': 10,
        'deleted': [3, 7, 12],
        'subjects': {'foo.bar': 50, 'baz.qux': 50},
      };
      var state = StreamState.fromJson(json);
      expect(state.numDeleted, 5);
      expect(state.numSubjects, 10);
      expect(state.deleted, [3, 7, 12]);
      expect(state.subjects, {'foo.bar': 50, 'baz.qux': 50});
    });

    test('fromJson defaults for missing extended fields', () {
      var json = {
        'messages': 0,
        'bytes': 0,
        'first_seq': 0,
        'first_ts': '2026-01-01T00:00:00Z',
        'last_seq': 0,
        'last_ts': '2026-01-01T00:00:00Z',
        'consumer_count': 0,
      };
      var state = StreamState.fromJson(json);
      expect(state.numDeleted, 0);
      expect(state.numSubjects, 0);
      expect(state.deleted, isNull);
      expect(state.subjects, isNull);
    });
  });

  group('PeerInfo', () {
    test('fromJson parses all fields', () {
      var peer = PeerInfo.fromJson({
        'name': 'n1-s1',
        'current': true,
        'offline': false,
        'active': 5000000000, // 5s in nanoseconds
        'lag': 42,
      });
      expect(peer.name, 'n1-s1');
      expect(peer.current, true);
      expect(peer.offline, false);
      expect(peer.active, Duration(seconds: 5));
      expect(peer.lag, 42);
    });

    test('fromJson defaults', () {
      var peer = PeerInfo.fromJson({});
      expect(peer.name, '');
      expect(peer.current, false);
      expect(peer.offline, false);
      expect(peer.active, Duration.zero);
      expect(peer.lag, 0);
    });
  });

  group('ClusterInfo', () {
    test('fromJson parses expanded fields', () {
      var cluster = ClusterInfo.fromJson({
        'name': 'my-cluster',
        'leader': 'n1-s1',
        'raft_group': 'RG-test',
        'leader_since': '2026-01-15T10:00:00Z',
        'replicas': [
          {'name': 'n2-s1', 'current': true, 'lag': 0, 'active': 1000000000},
          {'name': 'n3-s1', 'current': false, 'offline': true, 'lag': 100},
        ],
      });
      expect(cluster.name, 'my-cluster');
      expect(cluster.leader, 'n1-s1');
      expect(cluster.raftGroup, 'RG-test');
      expect(cluster.leaderSince, DateTime.utc(2026, 1, 15, 10));
      expect(cluster.replicas, isNotNull);
      expect(cluster.replicas!.length, 2);
      expect(cluster.replicas![0].name, 'n2-s1');
      expect(cluster.replicas![0].current, true);
      expect(cluster.replicas![1].offline, true);
      expect(cluster.replicas![1].lag, 100);
    });

    test('fromJson handles minimal response', () {
      var cluster = ClusterInfo.fromJson({'name': 'c1'});
      expect(cluster.name, 'c1');
      expect(cluster.raftGroup, isNull);
      expect(cluster.leaderSince, isNull);
      expect(cluster.replicas, isNull);
    });
  });

  group('StreamSourceInfo', () {
    test('fromJson parses all fields', () {
      var info = StreamSourceInfo.fromJson({
        'name': 'source-stream',
        'lag': 15,
        'active': 2000000000, // 2s
        'filter_subject': 'events.>',
        'subject_transforms': [
          {'src': 'events.>', 'dest': 'mirror.events.>'}
        ],
      });
      expect(info.name, 'source-stream');
      expect(info.lag, 15);
      expect(info.active, Duration(seconds: 2));
      expect(info.filterSubject, 'events.>');
      expect(info.subjectTransforms, isNotNull);
      expect(info.subjectTransforms!.length, 1);
    });

    test('fromJson defaults', () {
      var info = StreamSourceInfo.fromJson({'name': 'bare'});
      expect(info.lag, 0);
      expect(info.active, Duration.zero);
      expect(info.filterSubject, isNull);
      expect(info.subjectTransforms, isNull);
    });
  });

  group('StreamInfo cluster/mirror/sources', () {
    test('fromJson parses cluster, mirror, and sources', () {
      var json = {
        'config': {'name': 'TEST'},
        'created': '2026-01-01T00:00:00Z',
        'state': {
          'messages': 0,
          'bytes': 0,
          'first_seq': 0,
          'first_ts': '2026-01-01T00:00:00Z',
          'last_seq': 0,
          'last_ts': '2026-01-01T00:00:00Z',
          'consumer_count': 0,
        },
        'cluster': {
          'name': 'cluster-1',
          'leader': 'node-1',
        },
        'mirror': {
          'name': 'origin-stream',
          'lag': 5,
          'active': 1000000000,
        },
        'sources': [
          {'name': 'src-1', 'lag': 0},
          {'name': 'src-2', 'lag': 3},
        ],
      };
      var info = StreamInfo.fromJson(json);
      expect(info.cluster, isNotNull);
      expect(info.cluster!.name, 'cluster-1');
      expect(info.mirror, isNotNull);
      expect(info.mirror!.name, 'origin-stream');
      expect(info.mirror!.lag, 5);
      expect(info.sources, isNotNull);
      expect(info.sources!.length, 2);
      expect(info.sources![1].name, 'src-2');
    });

    test('fromJson without cluster/mirror/sources', () {
      var json = {
        'config': {'name': 'SIMPLE'},
        'created': '2026-01-01T00:00:00Z',
        'state': {
          'messages': 0,
          'bytes': 0,
          'first_seq': 0,
          'first_ts': '2026-01-01T00:00:00Z',
          'last_seq': 0,
          'last_ts': '2026-01-01T00:00:00Z',
          'consumer_count': 0,
        },
      };
      var info = StreamInfo.fromJson(json);
      expect(info.cluster, isNull);
      expect(info.mirror, isNull);
      expect(info.sources, isNull);
    });
  });

  group('PubAck', () {
    test('fromJson parses value field', () {
      var ack = PubAck.fromJson({
        'stream': 'test',
        'seq': 42,
        'duplicate': false,
        'val': 'my-value',
      });
      expect(ack.value, 'my-value');
      expect(ack.stream, 'test');
      expect(ack.seq, 42);
    });

    test('fromJson value defaults to null', () {
      var ack = PubAck.fromJson({
        'stream': 'test',
        'seq': 1,
      });
      expect(ack.value, isNull);
    });

    test('constructor accepts value', () {
      var ack = PubAck(stream: 's', seq: 1, value: 'v');
      expect(ack.value, 'v');
    });
  });

  group('Tier', () {
    test('fromJson parses all fields', () {
      var tier = Tier.fromJson({
        'memory': 1024,
        'storage': 2048,
        'reserved_memory': 512,
        'reserved_storage': 4096,
        'streams': 5,
        'consumers': 10,
        'limits': {
          'max_memory': 8192,
          'max_storage': 16384,
          'max_streams': 50,
          'max_consumers': 100,
          'max_ack_pending': 1000,
        },
      });
      expect(tier.memory, 1024);
      expect(tier.storage, 2048);
      expect(tier.reservedMemory, 512);
      expect(tier.reservedStore, 4096);
      expect(tier.streams, 5);
      expect(tier.consumers, 10);
      expect(tier.limits.maxMemory, 8192);
    });

    test('fromJson defaults', () {
      var tier = Tier.fromJson({});
      expect(tier.memory, 0);
      expect(tier.storage, 0);
      expect(tier.reservedMemory, 0);
      expect(tier.reservedStore, 0);
      expect(tier.streams, 0);
      expect(tier.consumers, 0);
    });
  });

  group('AccountInfo extended', () {
    test('fromJson parses reserved and tiers', () {
      var info = AccountInfo.fromJson({
        'memory': 1024,
        'storage': 2048,
        'streams': 3,
        'consumers': 6,
        'reserved_memory': 512,
        'reserved_storage': 1024,
        'api': {'total': 100, 'errors': 0},
        'limits': {'max_memory': 4096},
        'tiers': {
          'R1': {
            'memory': 256,
            'storage': 512,
            'streams': 1,
            'consumers': 2,
            'limits': {'max_memory': 2048},
          },
          'R3': {
            'memory': 768,
            'storage': 1536,
            'streams': 2,
            'consumers': 4,
            'limits': {'max_streams': 100},
          },
        },
      });
      expect(info.reservedMemory, 512);
      expect(info.reservedStore, 1024);
      expect(info.tiers, isNotNull);
      expect(info.tiers!.length, 2);
      expect(info.tiers!['R1']!.memory, 256);
      expect(info.tiers!['R3']!.streams, 2);
    });

    test('fromJson defaults for reserved and tiers', () {
      var info = AccountInfo.fromJson({});
      expect(info.reservedMemory, 0);
      expect(info.reservedStore, 0);
      expect(info.tiers, isNull);
    });
  });

  group('AccountLimits', () {
    test('fromJson', () {
      var limits = AccountLimits.fromJson({
        'max_memory': 100,
        'max_storage': 200,
        'max_streams': 10,
        'max_consumers': 20,
        'max_ack_pending': 500,
        'memory_max_stream_bytes': 1000,
        'store_max_stream_bytes': 2000,
        'max_bytes_required': true,
      });
      expect(limits.maxMemory, 100);
      expect(limits.maxStorage, 200);
      expect(limits.maxStreams, 10);
      expect(limits.maxConsumers, 20);
      expect(limits.maxAckPending, 500);
      expect(limits.memoryMaxStreamBytes, 1000);
      expect(limits.storeMaxStreamBytes, 2000);
      expect(limits.maxBytesRequired, isTrue);
    });

    test('defaults', () {
      var limits = AccountLimits.fromJson({});
      expect(limits.maxMemory, 0);
      expect(limits.maxBytesRequired, isFalse);
    });
  });
}
