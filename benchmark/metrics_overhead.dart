// Measures what turning on `onMetrics` costs per streamed token.
//
//   dart run benchmark/metrics_overhead.dart                 # JIT
//   dart compile exe benchmark/metrics_overhead.dart -o /tmp/bench && /tmp/bench
//
// Each run streams the same in-memory Claude-format answer through a real
// ResilientAiStreamClient (parser, adapter, reducer, default coalescing), so
// the number includes everything a token costs, not the recorder alone.
// Runs alternate off/on so machine noise hits both configurations alike.
import 'dart:convert';
import 'dart:io';
import 'dart:typed_data';

import 'package:resilient_ai_stream/resilient_ai_stream.dart';

const _tokensPerStream = 2000;
const _chunkBytes = 1024;
const _warmupRuns = 40;
const _measuredRunsPerConfig = 300;

List<Uint8List> _wireChunks() {
  final body = StringBuffer();
  for (var i = 0; i < _tokensPerStream; i++) {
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

Future<void> main() async {
  final chunks = _wireChunks();
  for (var i = 0; i < _warmupRuns; i++) {
    await _runOnce(chunks, measured: i.isEven);
  }
  final off = <int>[];
  final on = <int>[];
  for (var i = 0; i < _measuredRunsPerConfig; i++) {
    off.add(await _runOnce(chunks, measured: false));
    on.add(await _runOnce(chunks, measured: true));
  }
  final offMedian = _median(off);
  final onMedian = _median(on);
  String perToken(int micros) =>
      '${(micros * 1000 / _tokensPerStream).toStringAsFixed(0)} ns/token';
  final overhead = (onMedian - offMedian) * 100 / offMedian;
  stdout
    ..writeln('Dart ${Platform.version.split(' ').first}, '
        '${Platform.operatingSystem}, $_tokensPerStream tokens per stream, '
        '$_measuredRunsPerConfig runs each, medians:')
    ..writeln(
        '  metrics off: $offMedian us per stream (${perToken(offMedian)})')
    ..writeln('  metrics on:  $onMedian us per stream (${perToken(onMedian)})')
    ..writeln('  difference:  ${overhead.toStringAsFixed(1)}% '
        '(${perToken(onMedian - offMedian)})');
}
