import 'dart:convert';
import 'dart:typed_data';

import 'client.dart';
import 'types.dart';

/// Msg represents a message delivered by NATS.
class Msg {
  /// The subject describing the message.
  final String subject;

  /// The optional reply subject.
  final String? reply;

  /// The message payload.
  final Uint8List data;

  /// Optional headers.
  final Map<String, List<String>>? headers;

  /// The client that received this message (optional).
  final Client? client;

  Msg({
    required this.subject,
    this.reply,
    required this.data,
    this.headers,
    this.client,
  });

  String get stringData => String.fromCharCodes(data);

  bool get hasStatus => headers != null && headers!.containsKey('Status');
  int get statusCode =>
      hasStatus ? int.tryParse(headers!['Status']!.first) ?? 0 : 0;
  String get statusDescription =>
      hasStatus && headers!.containsKey('Description')
          ? headers!['Description']!.first
          : '';

  bool get isIdleHeartbeat => statusCode == 100;

  bool get isNoResponders =>
      statusCode == 503 &&
      statusDescription.toLowerCase().contains('no responders');

  void respond(Uint8List response, {Map<String, List<String>>? headers}) {
    if (reply == null || reply!.isEmpty) {
      throw errMsgNoReply;
    }
    if (client == null) {
      throw errMsgNotBound;
    }
    client!.publish(reply!, response, headers: headers);
  }

  void respondString(String response, {Map<String, List<String>>? headers}) {
    respond(Uint8List.fromList(utf8.encode(response)), headers: headers);
  }
}
