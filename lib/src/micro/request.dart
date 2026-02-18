import 'dart:convert';
import 'dart:typed_data';

import '../client.dart';
import '../common.dart';
import 'types.dart';

/// Request represents a service request available in the service handler.
abstract class ServiceRequest {
  /// The subject of the request.
  String get subject;

  /// The reply subject (inbox).
  String get reply;

  /// The request payload.
  Uint8List get data;

  /// The request headers.
  Map<String, List<String>> get headers;

  /// Sends the response for the request.
  void respond(Uint8List data, {Map<String, List<String>>? headers});

  /// Marshals the given response value to JSON and sends it.
  void respondJSON(Object? data, {Map<String, List<String>>? headers});

  /// Prepares and publishes an error response.
  void error(String code, String description,
      {Uint8List? data, Map<String, List<String>>? headers});
}

class ServiceRequestImpl implements ServiceRequest {
  final Client _client;
  final Msg _msg;
  NatsServiceError? _respondError;

  ServiceRequestImpl(this._client, this._msg);

  @override
  String get subject => _msg.subject;

  @override
  String get reply => _msg.reply ?? '';

  @override
  Uint8List get data => _msg.data;

  @override
  Map<String, List<String>> get headers => _msg.headers ?? {};

  NatsServiceError? get respondError => _respondError;

  @override
  void respond(Uint8List data, {Map<String, List<String>>? headers}) {
    if (reply.isEmpty) return;

    try {
      _client.publish(reply, data, headers: headers);
    } catch (e) {
      _respondError = NatsServiceError(subject, 'Error sending response', e);
      rethrow;
    }
  }

  @override
  void respondJSON(Object? data, {Map<String, List<String>>? headers}) {
    try {
      final jsonData = jsonEncode(data);
      respond(Uint8List.fromList(utf8.encode(jsonData)), headers: headers);
    } catch (e) {
      if (e is JsonUnsupportedObjectError) {
        _respondError =
            NatsServiceError(subject, 'Error marshaling response', e);
        throw NatsServiceError(subject, 'Error marshaling response', e);
      }
      rethrow;
    }
  }

  @override
  void error(String code, String description,
      {Uint8List? data, Map<String, List<String>>? headers}) {
    if (reply.isEmpty) return;

    final responseHeaders = headers ?? <String, List<String>>{};
    responseHeaders['Nats-Service-Error'] = [description];
    responseHeaders['Nats-Service-Error-Code'] = [code];

    try {
      _client.publish(reply, data ?? Uint8List(0), headers: responseHeaders);
      _respondError = NatsServiceError(subject, '$code: $description');
    } catch (e) {
      _respondError =
          NatsServiceError(subject, 'Error sending error response', e);
      rethrow;
    }
  }
}
