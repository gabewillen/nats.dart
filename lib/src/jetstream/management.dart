import 'dart:convert';
import 'dart:typed_data';

import '../client.dart';
import '../common.dart';
import 'types.dart';

class StreamManager {
  final Client _nc;
  final String _prefix;
  final Duration _timeout;
  final ClientTrace? _trace;

  StreamManager(this._nc, {
    String prefix = '\$JS.API',
    Duration timeout = const Duration(seconds: 5),
    ClientTrace? trace,
  })  : _prefix = prefix,
        _timeout = timeout,
        _trace = trace;

  Future<Msg> _tracedRequest(String subject, Uint8List data) async {
    _trace?.requestSent?.call(subject, data);
    var msg = await _nc.request(subject, data, timeout: _timeout);
    _trace?.responseReceived?.call(msg.subject, msg.data);
    return msg;
  }

  Future<StreamInfo> addStream(StreamConfig config) async {
    var payload = jsonEncode(config.toJson());
    var subject = '$_prefix.STREAM.CREATE.${config.name}';

    var msg = await _tracedRequest(
        subject, Uint8List.fromList(utf8.encode(payload)));
    var response = _parseResponse(msg.data);

    _checkError(response);

    return StreamInfo.fromJson(response);
  }

  Future<StreamInfo> updateStream(StreamConfig config) async {
    var payload = jsonEncode(config.toJson());
    var subject = '$_prefix.STREAM.UPDATE.${config.name}';

    var msg = await _tracedRequest(
        subject, Uint8List.fromList(utf8.encode(payload)));
    var response = _parseResponse(msg.data);

    _checkError(response);

    return StreamInfo.fromJson(response);
  }

  Future<bool> deleteStream(String name) async {
    var subject = '$_prefix.STREAM.DELETE.$name';
    var msg = await _tracedRequest(subject, Uint8List(0));
    var response = _parseResponse(msg.data);

    _checkError(response);

    return response['success'] == true;
  }

  Future<StreamInfo> streamInfo(String name) async {
    var subject = '$_prefix.STREAM.INFO.$name';
    var msg = await _tracedRequest(subject, Uint8List(0));
    var response = _parseResponse(msg.data);

    _checkError(response);

    return StreamInfo.fromJson(response);
  }

  Future<ConsumerInfo> addConsumer(String stream, ConsumerConfig config) async {
    var payload = jsonEncode({
      'stream_name': stream,
      'config': config.toJson(),
    });
    var subject = '$_prefix.CONSUMER.CREATE.$stream';
    if (config.durable != null) {
      subject = '$subject.${config.durable}';
    }

    var msg = await _tracedRequest(
        subject, Uint8List.fromList(utf8.encode(payload)));
    var response = _parseResponse(msg.data);

    _checkError(response);

    return ConsumerInfo.fromJson(response);
  }

  Future<ConsumerInfo> updateConsumer(
      String stream, ConsumerConfig config) async {
    var payload = jsonEncode({
      'stream_name': stream,
      'config': config.toJson(),
    });
    var subject = '$_prefix.CONSUMER.UPDATE.$stream';
    if (config.name != null) {
      subject = '$subject.${config.name}';
    } else if (config.durable != null) {
      subject = '$subject.${config.durable}';
    } else {
      throw Exception('Consumer name or durable required for update');
    }

    var msg = await _tracedRequest(
        subject, Uint8List.fromList(utf8.encode(payload)));
    var response = _parseResponse(msg.data);

    _checkError(response);

    return ConsumerInfo.fromJson(response);
  }

  Future<ConsumerInfo> consumerInfo(String stream, String consumer) async {
    var subject = '$_prefix.CONSUMER.INFO.$stream.$consumer';
    var msg = await _tracedRequest(subject, Uint8List(0));
    var response = _parseResponse(msg.data);

    _checkError(response);

    return ConsumerInfo.fromJson(response);
  }

  Future<bool> deleteConsumer(String stream, String consumer) async {
    var subject = '$_prefix.CONSUMER.DELETE.$stream.$consumer';
    var msg = await _tracedRequest(subject, Uint8List(0));
    var response = _parseResponse(msg.data);

    _checkError(response);

    return response['success'] == true;
  }

  Future<StoredMsg> getMsg(String stream, int seq) async {
    var subject = '$_prefix.STREAM.MSG.GET.$stream';
    var payload = jsonEncode({'seq': seq});

    var msg = await _tracedRequest(
        subject, Uint8List.fromList(utf8.encode(payload)));
    var response = _parseResponse(msg.data);

    _checkError(response);

    return StoredMsg.fromJson(response);
  }

  Future<StoredMsg> getLastMsg(String stream, String subject) async {
    var apiSubject = '$_prefix.STREAM.MSG.GET.$stream';
    var payload = jsonEncode({'last_by_subj': subject});

    var msg = await _tracedRequest(
        apiSubject, Uint8List.fromList(utf8.encode(payload)));
    var response = _parseResponse(msg.data);

    _checkError(response);

    return StoredMsg.fromJson(response);
  }

  Future<bool> unpinConsumer(
      String stream, String consumer, String group) async {
    var subject = '$_prefix.CONSUMER.UNPIN.$stream.$consumer';
    var payload = jsonEncode({'group': group});
    var msg = await _tracedRequest(
        subject, Uint8List.fromList(utf8.encode(payload)));
    var response = _parseResponse(msg.data);
    _checkError(response);
    return true;
  }

  Future<bool> deleteMsg(String stream, int seq) async {
    var subject = '$_prefix.STREAM.MSG.DELETE.$stream';
    var payload = jsonEncode({'seq': seq, 'no_erase': true});
    var msg = await _tracedRequest(
        subject, Uint8List.fromList(utf8.encode(payload)));
    var response = _parseResponse(msg.data);
    _checkError(response);
    return response['success'] == true;
  }

  Future<bool> secureDeleteMsg(String stream, int seq) async {
    var subject = '$_prefix.STREAM.MSG.DELETE.$stream';
    var payload = jsonEncode({'seq': seq, 'no_erase': false});
    var msg = await _tracedRequest(
        subject, Uint8List.fromList(utf8.encode(payload)));
    var response = _parseResponse(msg.data);
    _checkError(response);
    return response['success'] == true;
  }

  Future<bool> purgeStream(String stream,
      {String? subject, int? keep, int? seq}) async {
    var apiSubject = '$_prefix.STREAM.PURGE.$stream';
    var req = <String, dynamic>{};
    if (subject != null) req['filter'] = subject;
    if (keep != null) req['keep'] = keep;
    if (seq != null) req['seq'] = seq;

    var payload = jsonEncode(req);
    var msg = await _tracedRequest(
        apiSubject, Uint8List.fromList(utf8.encode(payload)));
    var response = _parseResponse(msg.data);

    _checkError(response);
    return response['success'] == true;
  }

  Future<StreamInfo> createOrUpdateStream(StreamConfig config) async {
    var payload = jsonEncode(config.toJson());
    var subject = '$_prefix.STREAM.CREATE.${config.name}';

    var msg = await _tracedRequest(
        subject, Uint8List.fromList(utf8.encode(payload)));
    var response = _parseResponse(msg.data);

    _checkError(response);

    return StreamInfo.fromJson(response);
  }

  Future<List<StreamInfo>> listStreams({String? subject}) async {
    var streams = <StreamInfo>[];
    int offset = 0;

    while (true) {
      var req = <String, dynamic>{'offset': offset};
      if (subject != null) req['subject'] = subject;

      var msg = await _tracedRequest('$_prefix.STREAM.LIST',
          Uint8List.fromList(utf8.encode(jsonEncode(req))));
      var response = _parseResponse(msg.data);

      _checkError(response);

      var total = response['total'] as int? ?? 0;
      var list = response['streams'] as List<dynamic>?;
      if (list != null) {
        for (var item in list) {
          streams.add(StreamInfo.fromJson(Map<String, dynamic>.from(item)));
        }
      }

      offset = streams.length;
      if (offset >= total) break;
    }

    return streams;
  }

  Future<List<String>> streamNames({String? subject}) async {
    var names = <String>[];
    int offset = 0;

    while (true) {
      var req = <String, dynamic>{'offset': offset};
      if (subject != null) req['subject'] = subject;

      var msg = await _tracedRequest('$_prefix.STREAM.NAMES',
          Uint8List.fromList(utf8.encode(jsonEncode(req))));
      var response = _parseResponse(msg.data);

      _checkError(response);

      var total = response['total'] as int? ?? 0;
      var list = response['streams'] as List<dynamic>?;
      if (list != null) {
        for (var item in list) {
          names.add(item as String);
        }
      }

      offset = names.length;
      if (offset >= total) break;
    }

    return names;
  }

  Future<List<String>> keyValueStoreNames() async {
    var streams = await streamNames(subject: 'KV_>');
    return streams
        .where((s) => s.startsWith('KV_'))
        .map((s) => s.substring(3))
        .toList();
  }

  Future<List<String>> objectStoreNames() async {
    var streams = await streamNames(subject: 'OBJ_>');
    return streams
        .where((s) => s.startsWith('OBJ_'))
        .map((s) => s.substring(4))
        .toList();
  }

  Future<String> streamNameBySubject(String subject) async {
    var names = await streamNames(subject: subject);
    if (names.isEmpty) {
      throw JetStreamApiError('no stream found for subject', 404);
    }
    return names.first;
  }

  Future<ConsumerInfo> createOrUpdateConsumer(
      String stream, ConsumerConfig config) async {
    var payload = jsonEncode({
      'stream_name': stream,
      'config': config.toJson(),
      'action': '',
    });

    var subject = '$_prefix.CONSUMER.CREATE.$stream';
    if (config.name != null && config.name!.isNotEmpty) {
      subject = '$subject.${config.name}';
      if (config.filterSubject != null && config.filterSubject!.isNotEmpty) {
        subject = '$subject.${config.filterSubject}';
      }
    } else if (config.durable != null && config.durable!.isNotEmpty) {
      subject = '$subject.${config.durable}';
    }

    var msg = await _tracedRequest(
        subject, Uint8List.fromList(utf8.encode(payload)));
    var response = _parseResponse(msg.data);

    _checkError(response);

    return ConsumerInfo.fromJson(response);
  }

  Future<ConsumerPauseResponse> pauseConsumer(
      String stream, String consumer, DateTime pauseUntil) async {
    var payload =
        jsonEncode({'pause_until': pauseUntil.toUtc().toIso8601String()});
    var subject = '$_prefix.CONSUMER.PAUSE.$stream.$consumer';

    var msg = await _tracedRequest(
        subject, Uint8List.fromList(utf8.encode(payload)));
    var response = _parseResponse(msg.data);

    _checkError(response);

    return ConsumerPauseResponse.fromJson(response);
  }

  Future<ConsumerPauseResponse> resumeConsumer(
      String stream, String consumer) async {
    var subject = '$_prefix.CONSUMER.PAUSE.$stream.$consumer';

    var msg = await _tracedRequest(
        subject, Uint8List.fromList(utf8.encode('{}')));
    var response = _parseResponse(msg.data);

    _checkError(response);

    return ConsumerPauseResponse.fromJson(response);
  }

  Future<AccountInfo> accountInfo() async {
    var subject = '$_prefix.INFO';

    var msg = await _tracedRequest(subject, Uint8List(0));
    var response = _parseResponse(msg.data);

    _checkError(response);

    return AccountInfo.fromJson(response);
  }

  Future<List<ConsumerInfo>> listConsumers(String stream) async {
    var consumers = <ConsumerInfo>[];
    int offset = 0;

    while (true) {
      var req = jsonEncode({'offset': offset});
      var msg = await _tracedRequest('$_prefix.CONSUMER.LIST.$stream',
          Uint8List.fromList(utf8.encode(req)));
      var response = _parseResponse(msg.data);

      _checkError(response);

      var total = response['total'] as int? ?? 0;
      var list = response['consumers'] as List<dynamic>?;
      if (list != null) {
        for (var item in list) {
          consumers.add(ConsumerInfo.fromJson(Map<String, dynamic>.from(item)));
        }
      }

      offset = consumers.length;
      if (offset >= total || list == null || list.isEmpty) break;
    }

    return consumers;
  }

  Future<List<String>> consumerNames(String stream) async {
    var names = <String>[];
    int offset = 0;

    while (true) {
      var req = jsonEncode({'offset': offset});
      var msg = await _tracedRequest('$_prefix.CONSUMER.NAMES.$stream',
          Uint8List.fromList(utf8.encode(req)));
      var response = _parseResponse(msg.data);

      _checkError(response);

      var total = response['total'] as int? ?? 0;
      var list = response['consumers'] as List<dynamic>?;
      if (list != null) {
        for (var item in list) {
          names.add(item as String);
        }
      }

      offset = names.length;
      if (offset >= total || list == null || list.isEmpty) break;
    }

    return names;
  }

  Map<String, dynamic> _parseResponse(Uint8List data) {
    try {
      return jsonDecode(utf8.decode(data));
    } catch (e) {
      throw Exception('Invalid JSON response from JetStream API');
    }
  }

  void _checkError(Map<String, dynamic> response) {
    if (response['error'] != null) {
      var err = response['error'];
      throw JetStreamApiError(err['description'] ?? 'Unknown JetStream Error',
          err['code'] ?? 500, err['err_code']);
    }
  }
}
