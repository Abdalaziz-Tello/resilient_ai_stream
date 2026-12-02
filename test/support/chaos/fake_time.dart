import 'dart:async';
import 'dart:collection';

/// A deterministic clock for code run inside [run]: timers and microtasks are
/// queued here and only advance when the test drives them.
///
/// Gives the chaos harness 30-second gaps and 60-second idle timeouts that run
/// in microseconds, and lets a test prove that no timer outlives a stream.
/// Owned here rather than taken from `fake_async`, to keep the package free of
/// dependencies, including test-only ones.
final class FakeTime {
  final Queue<void Function()> _microtasks = Queue<void Function()>();
  final List<_FakeTimer> _timers = <_FakeTimer>[];
  int _sequence = 0;

  /// Errors that escaped to the zone; a correct stream leaves this empty.
  final List<Object> uncaughtErrors = <Object>[];

  /// The stack trace of each entry in [uncaughtErrors], in the same order.
  final List<StackTrace> uncaughtStackTraces = <StackTrace>[];

  /// Fake time elapsed since this clock was created.
  Duration get elapsed => _elapsed;
  Duration _elapsed = Duration.zero;

  /// Number of timers still scheduled and not cancelled.
  int get pendingTimerCount => _timers.length;

  late final Zone _zone = Zone.current.fork(
    specification: ZoneSpecification(
      // Handlers must bind callbacks to the zone themselves, as the root
      // zone's do; otherwise work resumed later escapes the fake clock.
      scheduleMicrotask: (self, parent, zone, task) =>
          _microtasks.add(zone.bindCallbackGuarded(task)),
      createTimer: (self, parent, zone, duration, callback) {
        final bound = zone.bindCallbackGuarded(callback);
        return _schedule(duration, (_) => bound(), periodic: false);
      },
      createPeriodicTimer: (self, parent, zone, period, callback) {
        final bound = zone.bindUnaryCallbackGuarded(callback);
        return _schedule(period, bound, periodic: true);
      },
      handleUncaughtError: (self, parent, zone, error, stackTrace) {
        uncaughtErrors.add(error);
        uncaughtStackTraces.add(stackTrace);
      },
    ),
  );

  /// Runs [body] in the fake zone and returns its result.
  T run<T>(T Function() body) => _zone.run(body);

  /// Advances fake time, firing timers in due order, until [isDone] holds or
  /// nothing is left to run.
  ///
  /// Between steps it yields once to the real event loop. Some SDK callbacks
  /// never reach this zone: stream cancellation chains onto an internal future
  /// that lives in the root zone, and callbacks on a completed future are
  /// scheduled in that future's zone. They are ordinary microtasks, so one
  /// real yield runs them, in a fixed order, without any real time passing.
  ///
  /// Throws [StateError] if more than [maxSteps] timers fire, which means the
  /// code under test is looping instead of settling.
  Future<void> advanceUntil(bool Function() isDone,
      {int maxSteps = 100000}) async {
    var steps = 0;
    while (true) {
      await _settleMicrotasks();
      if (isDone()) return;
      if (!_zone.run(_fireNextTimer)) {
        await _settleMicrotasks();
        if (isDone() || _timers.isEmpty) return;
      }
      if (++steps > maxSteps) {
        throw StateError('Fake time did not settle after $maxSteps timers.');
      }
    }
  }

  /// Advances fake time until no timer or microtask is left.
  Future<void> advanceUntilIdle({int maxSteps = 100000}) =>
      advanceUntil(() => false, maxSteps: maxSteps);

  Future<void> _settleMicrotasks() async {
    do {
      _zone.run(_flushMicrotasks);
      await Future<void>.delayed(Duration.zero);
    } while (_microtasks.isNotEmpty);
  }

  void _flushMicrotasks() {
    while (_microtasks.isNotEmpty) {
      _microtasks.removeFirst()();
    }
  }

  bool _fireNextTimer() {
    if (_timers.isEmpty) return false;
    // Earliest due time first; equal due times fire in creation order.
    _timers.sort((a, b) {
      final byTime = a.dueAt.compareTo(b.dueAt);
      return byTime != 0 ? byTime : a.sequence.compareTo(b.sequence);
    });
    final timer = _timers.removeAt(0);
    if (timer.dueAt > _elapsed) _elapsed = timer.dueAt;
    timer.fire();
    _flushMicrotasks();
    return true;
  }

  _FakeTimer _schedule(
    Duration duration,
    void Function(Timer timer) callback, {
    required bool periodic,
  }) {
    final delay = duration.isNegative ? Duration.zero : duration;
    final timer = _FakeTimer(this, delay, callback, periodic, _sequence++);
    _timers.add(timer);
    return timer;
  }
}

final class _FakeTimer implements Timer {
  _FakeTimer(this._clock, this._interval, this._callback, this._periodic,
      this.sequence)
      : dueAt = _clock._elapsed + _interval;

  final FakeTime _clock;
  final Duration _interval;
  final void Function(Timer timer) _callback;
  final bool _periodic;
  final int sequence;
  Duration dueAt;
  int _ticks = 0;
  bool _isCancelled = false;

  @override
  bool get isActive => !_isCancelled && _clock._timers.contains(this);

  @override
  int get tick => _ticks;

  @override
  void cancel() {
    _isCancelled = true;
    _clock._timers.remove(this);
  }

  void fire() {
    _ticks++;
    if (_periodic && !_isCancelled) {
      dueAt += _interval;
      _clock._timers.add(this);
    }
    _callback(this);
  }
}
