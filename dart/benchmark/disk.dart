// Run the same AOT executable on a local directory with room for two snapshots.
import 'dart:convert';
import 'dart:io';
import 'package:deltasync/deltasync.dart';
import 'package:deltasync/deltasync_io.dart';
import 'ram.dart' show size, cursor, replay, edit, status, verify;

class _Meter implements SnapshotStore {
  final FileSnapshotStore files;
  int written = 0;
  _Meter(Directory dir) : files = FileSnapshotStore(dir);
  @override
  Future<String?> read(String key) => files.read(key);
  @override
  Future<void> write(String key, String value) {
    // All frames, IDs and cache metadata in this fixture are ASCII.
    written += value.length;
    return files.write(key, value);
  }

  @override
  Future<void> remove(String key) => files.remove(key);
}

Future<void> main(List<String> args) async {
  final dir = await Directory(args.single).createTemp('ds-disk-');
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

    await measure('snapshot', 1, (_) {});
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
    final retained = await dir
        .list()
        .cast<File>()
        .fold<int>(0, (n, f) => n + f.lengthSync());
    elapsed
      ..reset()
      ..start();
    final restored = await open().load(uri);
    elapsed.stop();
    metrics['load_us'] = elapsed.elapsedMicroseconds;
    verify(restored != null &&
        !restored.live &&
        restored.encode() == view.encode());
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
      'metrics': metrics
    }));
  } finally {
    await dir.delete(recursive: true);
  }
}
