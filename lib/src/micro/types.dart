import 'service.dart';

/// Configuration for a Service.
class ServiceConfig {
  /// Name of the service.
  final String name;

  /// Version of the service (SemVer).
  final String version;

  /// Description of the service.
  final String description;

  /// Metadata for the service.
  final Map<String, String> metadata;

  /// Default queue group for the service.
  final String queueGroup;

  /// Whether the queue group is disabled by default.
  final bool queueGroupDisabled;

  /// Optional endpoint configuration to add a default endpoint.
  final EndpointConfig? endpoint;

  /// Handler for custom stats.
  final StatsHandler? statsHandler;

  /// Handler for when the service is stopped.
  final DoneHandler? doneHandler;

  /// Handler for service errors.
  final ErrorHandler? errorHandler;

  ServiceConfig({
    required this.name,
    required this.version,
    this.description = '',
    this.metadata = const {},
    this.queueGroup = 'q',
    this.queueGroupDisabled = false,
    this.endpoint,
    this.statsHandler,
    this.doneHandler,
    this.errorHandler,
  });
}

/// Configuration for a Service Endpoint.
class EndpointConfig {
  final String subject;
  final ServiceHandler handler;
  final Map<String, String> metadata;
  final String? queueGroup;
  final bool queueGroupDisabled;
  final int? pendingMsgsLimit;
  final int? pendingBytesLimit;

  EndpointConfig({
    required this.subject,
    required this.handler,
    this.metadata = const {},
    this.queueGroup,
    this.queueGroupDisabled = false,
    this.pendingMsgsLimit,
    this.pendingBytesLimit,
  });
}

/// Identify a service instance.
class ServiceIdentity {
  final String name;
  final String id;
  final String version;
  final Map<String, String> metadata;

  ServiceIdentity({
    required this.name,
    required this.id,
    required this.version,
    required this.metadata,
  });

  Map<String, dynamic> toJson() {
    return {
      'name': name,
      'id': id,
      'version': version,
      'metadata': metadata,
    };
  }
}

/// Statistics for a service.
class Stats {
  final ServiceIdentity identity;
  final String type;
  final DateTime started;
  final List<EndpointStats> endpoints;

  Stats({
    required this.identity,
    required this.type,
    required this.started,
    required this.endpoints,
  });

  Map<String, dynamic> toJson() {
    return {
      ...identity.toJson(),
      'type': type,
      'started': started.toUtc().toIso8601String(),
      'endpoints': endpoints.map((e) => e.toJson()).toList(),
    };
  }
}

/// Statistics for a specific endpoint.
class EndpointStats {
  final String name;
  final String subject;
  final String queueGroup;
  int numRequests;
  int numErrors;
  String lastError;
  Duration processingTime;
  Duration averageProcessingTime;
  dynamic data; // Custom stats data

  EndpointStats({
    required this.name,
    required this.subject,
    required this.queueGroup,
    this.numRequests = 0,
    this.numErrors = 0,
    this.lastError = '',
    this.processingTime = Duration.zero,
    this.averageProcessingTime = Duration.zero,
    this.data,
  });

  Map<String, dynamic> toJson() {
    final map = <String, dynamic>{
      'name': name,
      'subject': subject,
      'queue_group': queueGroup,
      'num_requests': numRequests,
      'num_errors': numErrors,
      'last_error': lastError,
      'processing_time': processingTime.inMicroseconds * 1000, // nanoseconds
      'average_processing_time':
          averageProcessingTime.inMicroseconds * 1000, // nanoseconds
    };
    if (data != null) {
      map['data'] = data;
    }
    return map;
  }
}

/// Response for PING monitoring endpoint.
class Ping {
  final ServiceIdentity identity;
  final String type;

  Ping({
    required this.identity,
    required this.type,
  });

  Map<String, dynamic> toJson() {
    return {
      ...identity.toJson(),
      'type': type,
    };
  }
}

/// Information about a service.
class Info {
  final ServiceIdentity identity;
  final String type;
  final String description;
  final List<EndpointInfo> endpoints;

  Info({
    required this.identity,
    required this.type,
    required this.description,
    required this.endpoints,
  });

  Map<String, dynamic> toJson() {
    return {
      ...identity.toJson(),
      'type': type,
      'description': description,
      'endpoints': endpoints.map((e) => e.toJson()).toList(),
    };
  }
}

class EndpointInfo {
  final String name;
  final String subject;
  final String queueGroup;
  final Map<String, String> metadata;

  EndpointInfo({
    required this.name,
    required this.subject,
    required this.queueGroup,
    required this.metadata,
  });

  Map<String, dynamic> toJson() {
    return {
      'name': name,
      'subject': subject,
      'queue_group': queueGroup,
      'metadata': metadata,
    };
  }
}

/// Error returned by the service framework.
class NatsServiceError implements Exception {
  final String subject;
  final String description;
  final Object? error;

  NatsServiceError(this.subject, this.description, [this.error]);

  @override
  String toString() =>
      '$subject: $description${error != null ? ' ($error)' : ''}';
}

// Function typedefs
typedef StatsHandler = dynamic Function(EndpointStats endpoint);
typedef DoneHandler = void Function(Service service);
typedef ErrorHandler = void Function(Service service, NatsServiceError error);
