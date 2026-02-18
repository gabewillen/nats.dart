import 'dart:async';
import 'dart:convert';
import 'dart:typed_data';

import '../client.dart';
import '../common.dart';
import '../nuid.dart';
import '../types.dart' as core;
import 'request.dart';
import 'types.dart';

// --- Interfaces ---

/// Handler is a function used to respond to service requests.
typedef ServiceHandler = FutureOr<void> Function(ServiceRequest request);

/// Service exposes methods to operate on a service instance.
abstract class Service {
  /// Registers an endpoint with given name on a specific subject.
  Future<void> addEndpoint(String name, ServiceHandler handler,
      {String? subject,
      Map<String, String> metadata = const {},
      String? queueGroup,
      bool queueGroupDisabled = false,
      int? pendingMsgsLimit,
      int? pendingBytesLimit});

  /// Returns a Group interface, allowing for more complex endpoint topologies.
  Group addGroup(String name,
      {String? queueGroup, bool queueGroupDisabled = false});

  /// Returns the service info.
  Info info();

  /// Returns statistics for the service endpoint and all monitoring endpoints.
  Stats stats();

  /// Resets all statistics (for all endpoints) on a service instance.
  void reset();

  /// Drains the endpoint subscriptions and marks the service as stopped.
  Future<void> stop();

  /// Informs whether [stop] was executed on the service.
  bool get stopped;

  /// Returns the service identity.
  ServiceIdentity get identity;
}

/// Group allows for grouping endpoints on a service.
abstract class Group {
  /// Creates a new group, prefixed by this group's prefix.
  Group addGroup(String name,
      {String? queueGroup, bool queueGroupDisabled = false});

  /// Registers new endpoints on a service within this group.
  Future<void> addEndpoint(String name, ServiceHandler handler,
      {String? subject,
      Map<String, String> metadata = const {},
      String? queueGroup,
      bool queueGroupDisabled = false,
      int? pendingMsgsLimit,
      int? pendingBytesLimit});
}

// --- Implementation ---

const String _defaultQueueGroup = 'q';
const String _apiPrefix = '\$SRV';
final RegExp _semVerRegexp = RegExp(
    r'^(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)(?:-((?:0|[1-9]\d*|\d*[a-zA-Z-][0-9a-zA-Z-]*)(?:\.(?:0|[1-9]\d*|\d*[a-zA-Z-][0-9a-zA-Z-]*))*))?(?:\+([0-9a-zA-Z-]+(?:\.[0-9a-zA-Z-]+)*))?$');
final RegExp _nameRegexp = RegExp(r'^[A-Za-z0-9\-_]+$');
final RegExp _subjectRegexp = RegExp(r'^[^ >]*[>]?$');

/// Adds a microservice.
Future<Service> addService(Client client, ServiceConfig config) async {
  if (!_nameRegexp.hasMatch(config.name)) {
    throw NatsServiceError('validation',
        'service name: name should not be empty and should consist of alphanumerical characters, dashes and underscores');
  }
  if (!_semVerRegexp.hasMatch(config.version)) {
    throw NatsServiceError('validation',
        'version: version should not be empty should match the SemVer format');
  }
  if (config.queueGroup.isNotEmpty &&
      !_subjectRegexp.hasMatch(config.queueGroup)) {
    throw NatsServiceError(
        'validation', 'queue group: invalid queue group name');
  }

  final id = Nuid.nextGlobal();
  final service = MicroService(client, config, id);

  await service._start();
  return service;
}

class MicroService implements Service {
  final Client _client;
  final ServiceConfig _config;
  final String _id;
  final DateTime _started;

  final List<MicroEndpoint> _endpoints = [];
  final Map<String, StreamSubscription> _verbSubs = {};
  bool _stopped = false;

  // Internal StreamController for async callbacks to ensure sequential execution if needed?
  // nats.go uses a channel for callbacks. Dart event loop handles this naturally usually.

  MicroService(this._client, this._config, this._id)
      : _started = DateTime.now().toUtc();

  Future<void> _start() async {
    // Add default endpoint if configured
    if (_config.endpoint != null) {
      await addEndpoint(
        'default',
        _config.endpoint!.handler,
        subject: _config.endpoint!.subject,
        metadata: _config.endpoint!.metadata,
        queueGroup: _config.endpoint!.queueGroup,
        queueGroupDisabled: _config.endpoint!.queueGroupDisabled,
        pendingMsgsLimit: _config.endpoint!.pendingMsgsLimit,
        pendingBytesLimit: _config.endpoint!.pendingBytesLimit,
      );
    }

    // Setup internal monitoring subscriptions
    await _addVerbHandlers(_Verb.ping,
        () => Ping(identity: identity, type: 'io.nats.micro.v1.ping_response'));
    await _addVerbHandlers(_Verb.info, () => info());
    await _addVerbHandlers(_Verb.stats, () => stats());

    // Watch for connection closed?
    // nats.go wraps connection handlers.
    // In Dart, Client has statusStream.
    // We can listen to it.
    _client.statusStream.listen((status) {
      if (status == core.Status.closed) {
        stop();
      }
    });
  }

  @override
  ServiceIdentity get identity => ServiceIdentity(
        name: _config.name,
        id: _id,
        version: _config.version,
        metadata: _config.metadata,
      );

  @override
  Future<void> addEndpoint(String name, ServiceHandler handler,
      {String? subject,
      Map<String, String> metadata = const {},
      String? queueGroup,
      bool queueGroupDisabled = false,
      int? pendingMsgsLimit,
      int? pendingBytesLimit}) async {
    // Resolve defaults
    subject ??= name;

    if (!_nameRegexp.hasMatch(name)) {
      throw NatsServiceError('validation', 'invalid endpoint name');
    }
    // Simple check on subject, nats.go checks more
    if (subject.isEmpty) {
      throw NatsServiceError('validation', 'invalid endpoint subject');
    }

    String qGroup;
    if (queueGroupDisabled) {
      qGroup = '';
    } else if (queueGroup != null && queueGroup.isNotEmpty) {
      qGroup = queueGroup;
    } else if (_config.queueGroupDisabled) {
      qGroup = '';
    } else {
      qGroup =
          _config.queueGroup.isEmpty ? _defaultQueueGroup : _config.queueGroup;
    }

    final endpoint = MicroEndpoint(
      service: this,
      name: name,
      subject: subject,
      handler: handler,
      metadata: metadata,
      queueGroup: qGroup,
      pendingMsgsLimit: pendingMsgsLimit,
      pendingBytesLimit: pendingBytesLimit,
    );

    await endpoint.start();
    _endpoints.add(endpoint);
  }

  @override
  Group addGroup(String name,
      {String? queueGroup, bool queueGroupDisabled = false}) {
    String qGroup;
    if (queueGroupDisabled) {
      qGroup = '';
    } else if (queueGroup != null && queueGroup.isNotEmpty) {
      qGroup = queueGroup;
    } else {
      qGroup = _config
          .queueGroup; // Inherit from service config default? nats.go inherits.
      // Wait, nats.go resolveQueueGroup logic:
      // resolveQueueGroup(customQG, parentQG, disabled, parentDisabled)
      // Here parent is Service Config.
      if (_config.queueGroupDisabled) {
        qGroup = '';
      } else {
        qGroup = _config.queueGroup.isEmpty
            ? _defaultQueueGroup
            : _config.queueGroup;
      }
    }

    return MicroGroup(this, name, qGroup, queueGroupDisabled);
  }

  @override
  Info info() {
    return Info(
      identity: identity,
      type: 'io.nats.micro.v1.info_response',
      description: _config.description,
      endpoints: _endpoints.map((e) => e.info).toList(),
    );
  }

  @override
  Stats stats() {
    return Stats(
      identity: identity,
      type: 'io.nats.micro.v1.stats_response',
      started: _started,
      endpoints: _endpoints.map((e) {
        final st = e.stats;
        if (_config.statsHandler != null) {
          st.data = _config.statsHandler!(st);
        }
        return st;
      }).toList(),
    );
  }

  @override
  void reset() {
    for (var e in _endpoints) {
      e.reset();
    }
  }

  @override
  Future<void> stop() async {
    if (_stopped) return;
    _stopped = true;

    for (var e in _endpoints) {
      await e.stop();
    }
    for (var sub in _verbSubs.values) {
      await sub.cancel();
    }
    _verbSubs.clear();

    if (_config.doneHandler != null) {
      _config.doneHandler!(this);
    }
  }

  @override
  bool get stopped => _stopped;

  Future<void> _addVerbHandlers(_Verb verb, Object Function() generator) async {
    final verbStr = verb.toString().split('.').last.toUpperCase();

    // Handler wrapper
    void handle(Msg msg) {
      final req = ServiceRequestImpl(_client, msg);
      try {
        final response = generator();
        // Determine type of response
        if (response is Ping)
          req.respondJSON(response.toJson());
        else if (response is Info)
          req.respondJSON(response.toJson());
        else if (response is Stats)
          req.respondJSON(response.toJson());
        else
          req.respondJSON(response); // Fallback
      } catch (e) {
        if (_config.errorHandler != null) {
          _config.errorHandler!(this,
              NatsServiceError(msg.subject, 'Error handling $verbStr', e));
        }
        // Also send error response? nats.go sends 500.
        req.error('500', 'Error handling $verbStr request: $e');
      }
    }

    // 1. ALL: $SRV.<VERB>
    final allSubj = '$_apiPrefix.$verbStr';
    _verbSubs['$verbStr-all'] = _client.subscribe(allSubj).listen(handle);

    // 2. KIND: $SRV.<VERB>.<NAME>
    final kindSubj = '$_apiPrefix.$verbStr.${_config.name}';
    _verbSubs['$verbStr-kind'] = _client.subscribe(kindSubj).listen(handle);

    // 3. ID: $SRV.<VERB>.<NAME>.<ID>
    final idSubj = '$_apiPrefix.$verbStr.${_config.name}.$_id';
    _verbSubs['$verbStr-id'] = _client.subscribe(idSubj).listen(handle);
  }
}

enum _Verb { ping, stats, info }

class MicroGroup implements Group {
  final MicroService _service;
  final String _prefix;
  final String _queueGroup;
  final bool _queueGroupDisabled;

  MicroGroup(
      this._service, this._prefix, this._queueGroup, this._queueGroupDisabled);

  @override
  Future<void> addEndpoint(String name, ServiceHandler handler,
      {String? subject,
      Map<String, String> metadata = const {},
      String? queueGroup,
      bool queueGroupDisabled = false,
      int? pendingMsgsLimit,
      int? pendingBytesLimit}) async {
    // Resolve subject
    // nats.go: endpointSubject := fmt.Sprintf("%s.%s", g.prefix, subject)
    // if g.prefix == "" endpointSubject = subject

    subject ??= name;
    String endpointSubject = _prefix.isEmpty ? subject : '$_prefix.$subject';

    // Resolve QueueGroup
    String qGroup;
    if (queueGroupDisabled) {
      qGroup = '';
    } else if (queueGroup != null && queueGroup.isNotEmpty) {
      qGroup = queueGroup;
    } else if (_queueGroupDisabled) {
      qGroup = '';
    } else {
      qGroup = _queueGroup.isEmpty ? _defaultQueueGroup : _queueGroup;
    }

    await _service.addEndpoint(name, handler,
        subject: endpointSubject,
        metadata: metadata,
        queueGroup: qGroup,
        queueGroupDisabled:
            true, // Already resolved, so disable internal resolution?
        pendingMsgsLimit: pendingMsgsLimit,
        pendingBytesLimit: pendingBytesLimit);
  }

  @override
  Group addGroup(String name,
      {String? queueGroup, bool queueGroupDisabled = false}) {
    String newPrefix = _prefix.isEmpty ? name : '$_prefix.$name';

    String qGroup;
    if (queueGroupDisabled) {
      qGroup = '';
    } else if (queueGroup != null && queueGroup.isNotEmpty) {
      qGroup = queueGroup;
    } else if (_queueGroupDisabled) {
      qGroup = '';
    } else {
      qGroup = _queueGroup;
    }

    return MicroGroup(_service, newPrefix, qGroup,
        queueGroupDisabled || (qGroup.isEmpty && _queueGroupDisabled));
  }
}

class MicroEndpoint {
  final MicroService service;
  final String name;
  final String subject;
  final ServiceHandler handler;
  final Map<String, String> metadata;
  final String queueGroup;
  final int? pendingMsgsLimit;
  final int? pendingBytesLimit;

  StreamSubscription? _sub;

  // Stats
  int _numRequests = 0;
  int _numErrors = 0;
  String _lastError = '';
  Duration _processingTime = Duration.zero;

  MicroEndpoint({
    required this.service,
    required this.name,
    required this.subject,
    required this.handler,
    required this.metadata,
    required this.queueGroup,
    this.pendingMsgsLimit,
    this.pendingBytesLimit,
  });

  Future<void> start() async {
    final stream = service._client
        .subscribe(subject, queueGroup: queueGroup.isEmpty ? null : queueGroup);
    if (pendingMsgsLimit != null || pendingBytesLimit != null) {
      stream.setPendingLimits(
          messages: pendingMsgsLimit, bytes: pendingBytesLimit);
    }
    _sub = stream.listen(_handleMsg);
  }

  Future<void> _handleMsg(Msg msg) async {
    final req = ServiceRequestImpl(service._client, msg);
    final start = DateTime.now();
    bool errorCounted = false;
    try {
      await handler(req);
    } catch (e) {
      _numErrors++;
      _lastError = e.toString();
      errorCounted = true;

      // If handler didn't respond with error, we might want to log or invoke service error handler?
      // nats.go reqHandler:
      // if req.respondError != nil { endpoint.stats.NumErrors++; ... }
      // It seems nats.go relies on Request.Error() being called or Respond returning error.
      // If the handler itself crashes (panic), nats.go recovers? No, standard go panic.
      // In Dart, we catch exception.

      // We should try to send an error response if not already sent?
      // Only if reply subject exists.
      if (req.reply.isNotEmpty) {
        try {
          req.error('500', 'Internal Server Error',
              data: Uint8List.fromList(utf8.encode(e.toString())));
        } catch (_) {}
      }

      if (service._config.errorHandler != null) {
        service._config.errorHandler!(
            service, NatsServiceError(subject, 'Endpoint handler error', e));
      }
    } finally {
      final duration = DateTime.now().difference(start);
      _numRequests++;
      _processingTime += duration;

      // Check if request had respond error
      if (req.respondError != null && !errorCounted) {
        _numErrors++;
        _lastError = req.respondError!.toString();
      }
    }
  }

  Future<void> stop() async {
    await _sub?.cancel();
    _sub = null;
  }

  void reset() {
    _numRequests = 0;
    _numErrors = 0;
    _lastError = '';
    _processingTime = Duration.zero;
  }

  EndpointInfo get info => EndpointInfo(
        name: name,
        subject: subject,
        queueGroup: queueGroup,
        metadata: metadata,
      );

  EndpointStats get stats => EndpointStats(
        name: name,
        subject: subject,
        queueGroup: queueGroup,
        numRequests: _numRequests,
        numErrors: _numErrors,
        lastError: _lastError,
        processingTime: _processingTime,
        averageProcessingTime: _numRequests > 0
            ? Duration(
                microseconds: _processingTime.inMicroseconds ~/ _numRequests)
            : Duration.zero,
      );
}
