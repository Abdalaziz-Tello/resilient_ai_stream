// Runs the metrics-overhead benchmark on a phone, in release mode, and shows
// the report on screen and in the log (prefixed with BENCHMARK).
//
// lib/metrics_overhead_core.dart is a symlink to the repository's
// benchmark/metrics_overhead_core.dart, so the phone runs the exact same code
// as `dart run benchmark/metrics_overhead.dart`.
import 'dart:io';

import 'package:flutter/widgets.dart';

import 'metrics_overhead_core.dart';

void main() => runApp(const BenchmarkApp());

/// Shows the benchmark report once it has run.
class BenchmarkApp extends StatefulWidget {
  /// Creates the app.
  const BenchmarkApp({super.key});

  @override
  State<BenchmarkApp> createState() => _BenchmarkAppState();
}

class _BenchmarkAppState extends State<BenchmarkApp> {
  String _report = 'Running... (about a minute)';

  @override
  void initState() {
    super.initState();
    // Let the first frame render before the CPU-bound benchmark starts.
    WidgetsBinding.instance.addPostFrameCallback((_) => _run());
  }

  Future<void> _run() async {
    final report = await runMetricsOverheadBenchmark(
        'Flutter release, Dart ${Platform.version.split(' ').first}, '
        '${Platform.operatingSystem} ${Platform.operatingSystemVersion}, '
        '${Platform.numberOfProcessors} cores');
    for (final line in report.split('\n')) {
      debugPrint('BENCHMARK $line');
    }
    if (mounted) setState(() => _report = report);
  }

  @override
  Widget build(BuildContext context) => Directionality(
        textDirection: TextDirection.ltr,
        child: ColoredBox(
          color: const Color(0xFFFFFFFF),
          child: Padding(
            padding: const EdgeInsets.fromLTRB(16, 48, 16, 16),
            child: Text(_report,
                style: const TextStyle(
                    color: Color(0xFF000000),
                    fontSize: 13,
                    fontFamily: 'monospace')),
          ),
        ),
      );
}
