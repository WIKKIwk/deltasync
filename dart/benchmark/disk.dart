// Run the same AOT executable on a local directory with room for two snapshots.
import 'dart:convert';
import 'dart:io';
import 'package:deltasync/deltasync.dart';
import 'package:deltasync/deltasync_io.dart';
import 'ram.dart' show size, cursor, replay, edit, status, verify;

class _Meter extends FileSnapshotStore {
  int written = 0;
  _Meter(super.directory);
  @override
  Future<void> write(String key, String value) {
    // All frames, IDs and cache metadata in this fixture are ASCII.
    written += value.length;
    return super.write(key, value);
  }

  @override
  Future<void> append(String key, String value, int expectedBytes) {
    written += value.length;
    return super.append(key, value, expectedBytes);
  }
}

Future<void> main(List<String> args) async {
  final profile = args.contains('--restore');
  final sustained = args.contains('--sustained');
  final grouped = args.contains('--grouped');
  final long = args.contains('--long');
  final dir = await Directory(args
          .where((s) =>
              s != '--restore' &&
              s != '--sustained' &&
              s != '--grouped' &&
              s != '--long')
          .single)
      .createTemp('ds-disk-');
  try {
    final store = _Meter(dir);
    final uri = Uri.parse('wss://benchmark.invalid/items');
    ViewCache open() => ViewCache(store, scope: 'benchmark');
    final cache = open();
    final ids = List.generate(size, (i) => '${i + 1}');
    var view = DeltaView.decode(jsonEncode({
      'v': 1,
      'cursor': cursor(0),
      'rows': [
        for (var i = 0; i < size; i++)
          {'id': ids[i], 'priority': i + 1, 'status': 0}
      ]
    }));
    final metrics = <String, Object>{};
    final elapsed = Stopwatch();
    Future<void> measure(
        String name, int count, void Function(int) prepare) async {
      final times = <int>[], sizes = <int>[];
      for (var i = 0; i < count; i++) {
        prepare(i);
        store.written = 0;
        elapsed
          ..reset()
          ..start();
        await cache.save(uri, view);
        elapsed.stop();
        times.add(elapsed.elapsedMicroseconds);
        sizes.add(store.written);
      }
      times.sort();
      sizes.sort();
      metrics[name] = {
        'n': count,
        'p50_us': times[(count - 1) ~/ 2],
        'p95_us': times[(count * 95 + 99) ~/ 100 - 1],
        'median_bytes': sizes[(count - 1) ~/ 2],
        'total_bytes': sizes.reduce((a, b) => a + b)
      };
    }

    void apply(List<Map<String, dynamic>> changes) {
      view = DeltaView.decode(replay(view.revision, changes), previous: view);
    }

    // Open a new store and cache each time. Check all rows after the timer,
    // and time the first incremental edit to expose deferred indexing work.
    Future<void> restores(String name) async {
      final expected = view.encode();
      final probe = replay(view.revision, [status(0, -1)]);
      final times = <int>[], edits = <int>[];
      for (var i = 0; i < 5; i++) {
        final reader = ViewCache(FileSnapshotStore(dir), scope: 'benchmark');
        elapsed
          ..reset()
          ..start();
        final restored = (await reader.load(uri))!;
        elapsed.stop();
        times.add(elapsed.elapsedMicroseconds);
        elapsed
          ..reset()
          ..start();
        final updated = DeltaView.decode(probe, previous: restored);
        elapsed.stop();
        edits.add(elapsed.elapsedMicroseconds);
        verify(!restored.live &&
            updated.revision == view.revision + 1 &&
            updated.rows[name == 'base' ? 0 : 1]['status'] == -1 &&
            restored.encode() == expected);
      }
      metrics[name] = {'restore_us': times, 'first_edit_us': edits};
    }

    await measure('snapshot', 1, (_) {});
    if (profile) await restores('base');
    await measure(
        'status', 21, (i) => apply([status((7919 * i) % size, i + 1)]));
    await measure('replay32', 5,
        (i) => apply([for (var j = 0; j < 32; j++) status(j, 1000 + i)]));
    await measure('burst', 5, (i) {
      for (var j = 0; j < 9; j++) {
        apply([status(j, 2000 + i)]);
      }
    });
    final moved = [ids.last, ...ids.take(size - 1)];
    final forward = edit(ids, moved, [
      [0, size - 1, 1],
      [0, 0, size - 1]
    ]);
    final back = edit(moved, ids, [
      [0, 1, size - 1],
      [0, 0, 1]
    ]);
    await measure(
        'move',
        5,
        (i) => apply([
              {'edit': i.isEven ? forward : back}
            ]));
    // Cross several native pages with separately flushed single-row edits.
    // Keep the original workload unchanged for comparisons with past runs.
    if (sustained) {
      await measure('sustained', 501,
          (i) => apply([status((7919 * (i + 21)) % size, i + 22)]));
    }
    if (grouped) {
      await measure('groups32', 61,
          (i) => apply([for (var j = 0; j < 32; j++) status(j, 3000 + i)]));
      await measure('groups9', 61, (i) {
        for (var j = 0; j < 9; j++) {
          apply([status(j, 4000 + i)]);
        }
      });
    }
    // Much longer than the standard run, below the 4,096-batch roll-over.
    if (long) {
      await measure('long', 2001,
          (i) => apply([status((7919 * (i + 21)) % size, i + 22)]));
    }
    final files = await dir
        .list(recursive: true)
        .where((entry) => entry is File)
        .cast<File>()
        .toList();
    final retained = files.fold<int>(0, (n, f) => n + f.lengthSync());
    verify(retained ==
        metrics.values
            .whereType<Map<String, int>>()
            .fold<int>(0, (n, m) => n + m['total_bytes']!));
    // Time a new instance without any retained writer state.
    final reader = ViewCache(FileSnapshotStore(dir), scope: 'benchmark');
    elapsed
      ..reset()
      ..start();
    final restored = await reader.load(uri);
    elapsed.stop();
    metrics['load_us'] = elapsed.elapsedMicroseconds;
    verify(restored != null &&
        !restored.live &&
        restored.encode() == view.encode());
    if (profile) await restores('journal');
    final client = DeltaSync(uri, cache: cache);
    elapsed
      ..reset()
      ..start();
    await client.close(clearCache: true);
    elapsed.stop();
    metrics['logout_us'] = elapsed.elapsedMicroseconds;
    verify(await dir.list().isEmpty && await open().load(uri) == null);
    print(jsonEncode({
      'sdk': Platform.version.split(' ').first,
      'rows': size,
      'revision': view.revision,
      'retained_bytes': retained,
      'files': files.length,
      'metrics': metrics
    }));
  } finally {
    await dir.delete(recursive: true);
  }
}
