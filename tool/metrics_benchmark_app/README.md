# Metrics overhead on an Android phone

Runs `benchmark/metrics_overhead_core.dart` (the same benchmark as
`dart run benchmark/metrics_overhead.dart`) inside a release-mode Flutter app,
so the numbers come from the phone's CPU with AOT-compiled code.

1. Connect the phone with USB debugging enabled; `adb devices` must list it.
2. From this folder:

   ```sh
   flutter run --release
   ```

3. The report appears on screen and in the log, on lines starting with
   `BENCHMARK`. Note the phone model and Android version next to it.

This folder is not part of the published package.
