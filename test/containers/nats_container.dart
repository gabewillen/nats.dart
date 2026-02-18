import 'package:testainers/testainers.dart';

/// A testainers container for NATS server.
///
/// Starts a NATS server in a Docker container with optional JetStream support
/// and authentication.
class TestainersNats extends Testainers {
  int? _port;
  final bool jetStream;
  final List<String> extraArgs;

  TestainersNats({
    int? port,
    this.jetStream = true,
    this.extraArgs = const [],
    super.config = const TestainersConfig(
      bootSleep: Duration(seconds: 2),
    ),
    super.name,
    super.image = 'nats',
    super.tag = 'latest',
    super.ports = const <int, int>{},
    super.env = const <String, String>{},
    super.detached = true,
    super.remove = true,
  }) : _port = port;

  /// The host port mapped to the container's NATS port (4222).
  int get port => _port ?? -1;

  /// The NATS connection URL.
  String get url => 'nats://127.0.0.1:$port';

  @override
  Future<Map<int, int>> portsFilter(Map<int, int> ports) async {
    _port ??= await TestainersUtils.generatePort();
    return <int, int>{...ports, _port!: 4222};
  }

  @override
  Future<List<String>> commandFilter(List<String> command) async {
    return [
      if (jetStream) '-js',
      ...extraArgs,
      ...command,
    ];
  }
}
