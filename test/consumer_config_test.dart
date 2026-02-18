import 'package:nats/nats.dart';
import 'package:test/test.dart';

void main() {
  group('ConsumerConfig', () {
    test('serialization of new fields', () {
      var config = ConsumerConfig(
        priorityPolicy: PriorityPolicy.pinned,
        pinnedTTL: Duration(seconds: 5),
        priorityGroups: ['group1', 'group2'],
      );

      var json = config.toJson();
      expect(json['priority_policy'], 'pinned_client');
      expect(json['priority_timeout'], 5000000000); // nanoseconds
      expect(json['priority_groups'], ['group1', 'group2']);

      var parsed = ConsumerConfig.fromJson(json);
      expect(parsed.priorityPolicy, PriorityPolicy.pinned);
      expect(parsed.pinnedTTL, Duration(seconds: 5));
      expect(parsed.priorityGroups, ['group1', 'group2']);
    });

    test('defaults', () {
      var config = ConsumerConfig();
      var json = config.toJson();
      expect(json['priority_policy'], null);
      expect(json['priority_timeout'], null);
      expect(json['priority_groups'], null);

      var parsed = ConsumerConfig.fromJson({});
      expect(parsed.priorityPolicy, PriorityPolicy.none);
      expect(parsed.pinnedTTL, null);
      expect(parsed.priorityGroups, null);
    });
  });

  group('ConsumerInfo', () {
    test('deserialization with priority groups', () {
      var json = <String, dynamic>{
        'stream_name': 's',
        'name': 'c',
        'config': <String, dynamic>{},
        'created': '2022-01-01T00:00:00Z',
        'ts': '2022-01-01T00:00:00Z',
        'priority_groups': [
          <String, dynamic>{
            'group': 'g1',
            'pinned_client_id': 'client1',
            'pinned_ts': '2022-01-01T00:00:00Z'
          }
        ]
      };

      var info = ConsumerInfo.fromJson(json);
      expect(info.priorityGroups, isNotNull);
      expect(info.priorityGroups!.length, 1);
      expect(info.priorityGroups![0].group, 'g1');
      expect(info.priorityGroups![0].pinnedClientId, 'client1');
      expect(info.priorityGroups![0].pinnedTs,
          DateTime.parse('2022-01-01T00:00:00Z'));
    });
  });
}
