import '../../domain/failures/ai_stream_failure.dart';

/// Throws [ProtocolParseStreamFailure] if [data], which failed to decode with
/// [error], was meant to be a JSON object.
///
/// [data] is the trimmed `data` of one SSE event. A payload that starts with
/// `{` was sent as a JSON object; if it does not decode, it arrived corrupted,
/// for example as two events with no blank line between them, or as a line
/// split by a stray carriage return. Failing keeps every event applied so far
/// and makes the corruption visible, instead of silently skipping the event or
/// showing raw JSON as answer text.
///
/// Returns normally for any other payload, so an adapter can still treat it as
/// not belonging to its protocol, or as plain text.
void rejectMalformedJsonObject(
  String data,
  FormatException error,
  StackTrace stackTrace,
) {
  if (!data.startsWith('{')) return;
  throw ProtocolParseStreamFailure(
    message: 'Malformed JSON in an SSE event '
        '(${data.length} characters): ${error.message}',
    cause: error,
    stackTrace: stackTrace,
  );
}
