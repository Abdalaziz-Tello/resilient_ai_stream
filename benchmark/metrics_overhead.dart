// Measures what turning on `onMetrics` costs per streamed token.
//
//   dart run benchmark/metrics_overhead.dart                 # JIT
//   dart compile exe benchmark/metrics_overhead.dart -o /tmp/bench && /tmp/bench
//
// For an Android phone, see tool/metrics_benchmark_app/README.md in the
// source repository (not included in the published package).
//
// Each run streams the same in-memory Claude-format answer through a real
// ResilientAiStreamClient (parser, adapter, reducer, default coalescing), so
// the number includes everything a token costs, not the recorder alone.
// Runs alternate off/on so machine noise hits both configurations alike.
import 'dart:io';

import 'metrics_overhead_core.dart';

Future<void> main() async {
  stdout.writeln(await runMetricsOverheadBenchmark(
      'Dart ${Platform.version.split(' ').first}, ${Platform.operatingSystem}'));
}
