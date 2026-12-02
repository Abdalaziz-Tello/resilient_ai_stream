// The metrics-overhead benchmark, shared by the command-line runner
// (benchmark/metrics_overhead.dart) and the Android app
// (tool/metrics_benchmark_app). No dart:io, so it runs inside Flutter.
import 'dart:convert';
import 'dart:typed_data';

import 'package:resilient_ai_stream/resilient_ai_stream.dart';

/// Text deltas per benchmarked stream.
const tokensPerStream = 2000;
const _chunkBytes = 1024;
const _warmupRuns = 40;

/// Measured runs per configuration (metrics off, metrics on).
const measuredRunsPerConfig = 300;

List<Uint8List> _wireChunks() {
  final body = StringBuffer();
  for (var i = 0; i < tokensPerStream; i++) {
    body.write('event: content_block_delta\ndata: ${jsonEncode({
          'type': 'content_block_delta',
          'index': 0,
          'delta': {'type': 'text_delta', 'text': 'tok$i '},
        })}\n\n');
  }
  body.write('event: message_stop\ndata: {"type":"message_stop"}\n\n');
  final bytes = utf8.encode(body.toString());
  return [
    for (var start = 0; start < bytes.length; start += _chunkBytes)
      Uint8List.fromList(bytes.sublist(
          start,
          start + _chunkBytes > bytes.length
              ? bytes.length
              : start + _chunkBytes)),
  ];
}

Future<int> _runOnce(List<Uint8List> chunks, {required bool measured}) async {
  var reports = 0;
  final client = ResilientAiStreamClient(
    adapter: const ClaudeSseAdapter(),
    transport: CustomCallbackTransport(
        onOpenStream: (_) async => Stream.fromIterable(chunks)),
    onMetrics: measured ? (_) => reports++ : null,
  );
  final stopwatch = Stopwatch()..start();
  final last = await client
      .stream(AiStreamRequest(url: Uri.parse('https://bench.example')))
      .last;
  stopwatch.stop();
  await client.dispose();
  if (last is! AiStreamCompleted || (measured && reports != 1)) {
    throw StateError('benchmark stream did not complete correctly');
  }
  return stopwatch.elapsedMicroseconds;
}

int _median(List<int> values) => (values.toList()..sort())[values.length ~/ 2];

/// Runs the benchmark and returns a short report, one fact per line.
///
/// [platform] describes the device, for the first line of the report.
Future<String> runMetricsOverheadBenchmark(String platform) async {
  final chunks = _wireChunks();
  for (var i = 0; i < _warmupRuns; i++) {
    await _runOnce(chunks, measured: i.isEven);
  }
  final off = <int>[];
  final on = <int>[];
  for (var i = 0; i < measuredRunsPerConfig; i++) {
    off.add(await _runOnce(chunks, measured: false));
    on.add(await _runOnce(chunks, measured: true));
  }
  final offMedian = _median(off);
  final onMedian = _median(on);
  String perToken(int micros) =>
      '${(micros * 1000 / tokensPerStream).toStringAsFixed(0)} ns/token';
  final overhead = (onMedian - offMedian) * 100 / offMedian;
  return [
    '$platform, $tokensPerStream tokens per stream, '
        '$measuredRunsPerConfig runs each, medians:',
    '  metrics off: $offMedian us per stream (${perToken(offMedian)})',
    '  metrics on:  $onMedian us per stream (${perToken(onMedian)})',
    '  difference:  ${overhead.toStringAsFixed(1)}% '
        '(${perToken(onMedian - offMedian)})',
  ].join('\n');
}
