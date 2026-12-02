import 'dart:convert';

import 'package:resilient_ai_stream/resilient_ai_stream.dart';
import 'package:test/test.dart';

/// One wire protocol: how a text token and the completion event are encoded,
/// and the adapter that reads it.
final class _Protocol {
  const _Protocol(this.name, this.adapter, this.token, this.completion);

  final String name;
  final AiStreamAdapter adapter;
  final Map<String, dynamic> Function(String text) token;
  final String completion;
}

final _protocols = <_Protocol>[
  _Protocol(
    'Claude',
    const ClaudeSseAdapter(),
    (t) => {
      'type': 'content_block_delta',
      'index': 0,
      'delta': {'type': 'text_delta', 'text': t},
    },
    '{"type":"message_stop"}',
  ),
  _Protocol(
    'OpenAI Chat',
    const OpenAiSseAdapter(),
    (t) => {
      'choices': [
        {
          'index': 0,
          'delta': {'content': t},
        },
      ],
    },
    '[DONE]',
  ),
  _Protocol(
    'OpenAI Responses',
    const OpenAiResponsesSseAdapter(),
    (t) => {'type': 'response.output_text.delta', 'delta': t},
    '{"type":"response.completed","response":{}}',
  ),
  _Protocol(
    'custom RAG envelope',
    const CustomRagAdapter(),
    (t) => {'text': t},
    '{"done":true}',
  ),
  _Protocol(
    'Claude via claudeAndCustomRag (default adapter)',
    CompositeAiAdapter.claudeAndCustomRag(),
    (t) => {
      'type': 'content_block_delta',
      'index': 0,
      'delta': {'type': 'text_delta', 'text': t},
    },
    '{"type":"message_stop"}',
  ),
  _Protocol(
    'OpenAI Chat via universal()',
    CompositeAiAdapter.universal(),
    (t) => {
      'choices': [
        {
          'index': 0,
          'delta': {'content': t},
        },
      ],
    },
    '[DONE]',
  ),
];

// Arabic and emoji, so the frames are multi-byte throughout.
const _tokens = ['مرحبا ', 'بك 👋🏽 ', 'في الاختبار'];

/// Runs [wire] through a client and returns every state plus the number of
/// times the transport was opened.
Future<(List<AiStreamState>, int)> _run(
  AiStreamAdapter adapter,
  String wire, {
  StreamRecovery recovery = StreamRecovery.none,
}) async {
  var opens = 0;
  final client = ResilientAiStreamClient(
    adapter: adapter,
    recovery: recovery,
    retryPolicy: const ExponentialBackoffPolicy(initialDelay: Duration.zero),
    uiCoalesceInterval: Duration.zero,
    transport: CustomCallbackTransport(onOpenStream: (_) async {
      opens++;
      return Stream.value(utf8.encode(wire));
    }),
  );
  final states = await client
      .stream(AiStreamRequest(url: Uri.parse('https://offline.example/s')))
      .toList();
  await client.dispose();
  return (states, opens);
}

void _expectPreservedFailure(List<AiStreamState> states, String reason) {
  final last = states.last;
  expect(last, isA<AiStreamFailed>(), reason: reason);
  expect((last as AiStreamFailed).failure, isA<ProtocolParseStreamFailure>(),
      reason: reason);
  // Caught by the JSON rule or, for a stray CR, already by the line rule.
  expect(last.failure.message, startsWith('Malformed'), reason: reason);
  // Exactly the token before the corrupt event: nothing lost, nothing added.
  expect(last.snapshot.text, _tokens.first, reason: reason);
  expect(states.whereType<AiStreamCompleted>(), isEmpty, reason: reason);
}

void main() {
  group('a malformed event fails visibly and keeps the answer so far', () {
    for (final p in _protocols) {
      String frame(String json) => 'data: $json\n\n';
      String token(int i) => jsonEncode(p.token(_tokens[i]));

      test('${p.name}: two events with no blank line between them', () async {
        // Event 2 and event 3 run together into one event with two data lines.
        final wire = '${frame(token(0))}'
            'data: ${token(1)}\ndata: ${token(2)}\n\n'
            '${frame(p.completion)}';
        final (states, _) = await _run(p.adapter, wire);
        _expectPreservedFailure(states, p.name);
      });

      test('${p.name}: a stray carriage return inside an event', () async {
        // CR is an SSE line terminator, so it cuts event 2's JSON in half.
        final broken = token(1);
        final cut = broken.length ~/ 2;
        final wire = frame(token(0)) +
            frame('${broken.substring(0, cut)}\r${broken.substring(cut)}') +
            frame(token(2)) +
            frame(p.completion);
        final (states, _) = await _run(p.adapter, wire);
        _expectPreservedFailure(states, p.name);
      });
    }
  });

  test('a malformed event is not retried by the default retry policy',
      () async {
    final p = _protocols.first;
    final wire = 'data: ${jsonEncode(p.token(_tokens[0]))}\n\n'
        'data: {"type":"content_block_delta"\n\n'
        'data: ${p.completion}\n\n';
    final (states, opens) =
        await _run(p.adapter, wire, recovery: StreamRecovery.restart);
    _expectPreservedFailure(states, 'restart');
    expect(opens, 1);
    expect(states.whereType<AiStreamReconnecting>(), isEmpty);
  });

  group('unchanged behaviour', () {
    test('valid JSON events of unknown types are still ignored', () async {
      final wire = 'data: {"type":"ping"}\n\n'
          'data: {"type":"some_future_event","x":1}\n\n'
          'data: ${jsonEncode(_protocols.first.token('نص'))}\n\n'
          'data: {"type":"message_stop"}\n\n';
      final (states, _) = await _run(const ClaudeSseAdapter(), wire);
      expect(states.last, isA<AiStreamCompleted>());
      expect(states.last.snapshot.text, 'نص');
    });

    test('plain-text custom backends still stream text', () async {
      const wire = 'data: مرحبا \n\ndata: بك\n\ndata: [DONE]\n\n';
      for (final adapter in [
        const CustomRagAdapter(),
        CompositeAiAdapter.claudeAndCustomRag(),
      ]) {
        final (states, _) = await _run(adapter, wire);
        expect(states.last, isA<AiStreamCompleted>());
        expect(states.last.snapshot.text, 'مرحبا بك');
      }
    });
  });

  test(
      'behaviour change: a plain-text chunk that starts with "{" but is not '
      'JSON is now reported as malformed', () async {
    const wire = 'data: مرحبا\n\ndata: {not json\n\ndata: [DONE]\n\n';
    final (states, _) = await _run(const CustomRagAdapter(), wire);
    final last = states.last as AiStreamFailed;
    expect(last.failure, isA<ProtocolParseStreamFailure>());
    expect(last.snapshot.text, 'مرحبا');
  });
}
