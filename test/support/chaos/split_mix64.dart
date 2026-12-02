/// SplitMix64 (Steele, Lea and Flood, 2014): the chaos harness's only source
/// of randomness.
///
/// The repository owns this generator instead of using `dart:math`'s `Random`,
/// whose algorithm is not guaranteed to stay the same across SDK versions: a
/// seed printed by a failing CI run must reproduce the same fault schedule on
/// any later SDK. It relies on 64-bit wrap-around arithmetic, so it runs on
/// the Dart VM only, not when compiled to JavaScript.
final class SplitMix64 {
  /// Creates a generator whose whole output sequence is fixed by [seed].
  SplitMix64(int seed) : _state = seed;

  int _state;

  /// Returns the next 64-bit output as a signed Dart `int`.
  int nextInt64() {
    _state += 0x9e3779b97f4a7c15;
    var z = _state;
    z = (z ^ (z >>> 30)) * 0xbf58476d1ce4e5b9;
    z = (z ^ (z >>> 27)) * 0x94d049bb133111eb;
    return z ^ (z >>> 31);
  }

  /// Returns a value in `[0, bound)`; [bound] must be positive.
  int nextInt(int bound) {
    assert(bound > 0, 'bound must be positive');
    return (nextInt64() >>> 1) % bound;
  }

  /// Returns a value in `[min, max]`, both inclusive.
  int nextIntInRange(int min, int max) => min + nextInt(max - min + 1);

  /// Returns one element of the non-empty [items].
  T pick<T>(List<T> items) => items[nextInt(items.length)];
}

/// Derives an independent stream seed from [seed] and a [salt].
///
/// Mixing through one SplitMix64 step keeps the per-connection streams of
/// consecutive seeds uncorrelated.
int deriveSeed(int seed, int salt) =>
    SplitMix64(seed ^ (salt * 0x632be59bd9b4e019)).nextInt64();
