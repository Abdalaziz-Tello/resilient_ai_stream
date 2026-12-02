// The chaos harness is only useful if a seed printed by a failing CI run
// reproduces the exact same faults later. These tests pin that.
//
// To refresh the fingerprint table after a deliberate generator change:
//   CHAOS_PRINT_FINGERPRINTS=1 dart test test/chaos_determinism_test.dart
// then review the diff. CI never regenerates it.
import 'dart:convert';
import 'dart:io';

import 'package:test/test.dart';

import 'support/chaos/chaos_plan.dart';
import 'support/chaos/scripted_server.dart';
import 'support/chaos/split_mix64.dart';

/// FNV-1a, 64-bit, over [bytes]; 64-bit wrap-around is intended.
int _fnv1a64(List<int> bytes) {
  var hash = 0xcbf29ce484222325;
  for (final byte in bytes) {
    hash = (hash ^ byte) * 0x100000001b3;
  }
  return hash;
}

String _unsigned(int value) => BigInt.from(value).toUnsigned(64).toString();

/// Fingerprints a plan: its description plus the first connection's bytes.
String _fingerprint(FaultProfile profile, int seed) {
  final plan = ChaosPlan.generate(profile, seed);
  final wire = ScriptedServer(plan).respond(0, null);
  return _unsigned(_fnv1a64([...utf8.encode(plan.describe()), ...wire.bytes]))
      .padLeft(20, '0');
}

// Computed once from the harness and reviewed; a change means the generator
// changed, and old seeds no longer reproduce old failures.
const _pinnedFingerprints = <String, String>{
  'boundarySplits/0': '00016868944543207621',
  'latencyAndGaps/1': '01214421951532636086',
  'dropMidStream/2': '09434942244124302910',
  'truncatedEvent/3': '15525982897878124659',
  'cleanEarlyClose/4': '07931958524350638281',
  'repeatedReconnects/5': '06786927607298697488',
  'malformedSse/6': '14976809543612313368',
};

void main() {
  test('SplitMix64 matches an independent reference implementation', () {
    // Expected values come from a separate Python implementation of the
    // published algorithm, not from this Dart code. Seed 1234567 also matches
    // the published reference vectors.
    const reference = <int, List<String>>{
      0: [
        '16294208416658607535',
        '7960286522194355700',
        '487617019471545679',
        '17909611376780542444',
        '1961750202426094747',
      ],
      1234567: [
        '6457827717110365317',
        '3203168211198807973',
        '9817491932198370423',
        '4593380528125082431',
        '16408922859458223821',
      ],
      -1: [
        '16490336266968443936',
        '16834447057089888969',
        '4048727598324417001',
        '7862637804313477842',
        '13015481187462834606',
      ],
    };
    reference.forEach((seed, expected) {
      final rng = SplitMix64(seed);
      final actual = [for (var i = 0; i < 5; i++) _unsigned(rng.nextInt64())];
      expect(actual, expected, reason: 'seed $seed');
    });
  });

  test('the same seed gives the same plan and the same bytes', () {
    for (final profile in FaultProfile.values) {
      for (var seed = 0; seed < 50; seed++) {
        final a = ChaosPlan.generate(profile, seed);
        final b = ChaosPlan.generate(profile, seed);
        expect(a.describe(), b.describe(), reason: '${profile.name}/$seed');
        expect(ScriptedServer(a).respond(0, null).bytes,
            ScriptedServer(b).respond(0, null).bytes,
            reason: '${profile.name}/$seed');
      }
    }
  });

  test('the fault generator has not changed', () {
    final actual = {
      for (final key in _pinnedFingerprints.keys)
        key: _fingerprint(FaultProfile.values.byName(key.split('/').first),
            int.parse(key.split('/').last)),
    };
    if (Platform.environment['CHAOS_PRINT_FINGERPRINTS'] == '1') {
      actual.forEach((k, v) => print("  '$k': '$v',"));
    }
    expect(actual, _pinnedFingerprints,
        reason: 'The generator changed, so seeds in old CI logs no longer '
            'reproduce old failures. If intended, refresh the table (see the '
            'top of this file) and say so in the commit message.');
  });

  test('the harness reads no clock and no ambient randomness', () {
    // A single DateTime.now() or Random() would make seeds unreproducible.
    final banned = RegExp(r'\bRandom\s*\(|DateTime\.now|\bStopwatch\b');
    final comment = RegExp(r'//[^\n]*');
    final offenders = <String>[];
    for (final file in Directory('test/support/chaos')
        .listSync(recursive: true)
        .whereType<File>()
        .where((f) => f.path.endsWith('.dart'))) {
      final code = file.readAsStringSync().replaceAll(comment, '');
      for (final match in banned.allMatches(code)) {
        offenders.add('${file.path}: ${match.group(0)}');
      }
    }
    expect(offenders, isEmpty,
        reason:
            'Use SplitMix64 and FakeTime instead:\n${offenders.join('\n')}');
  });
}
