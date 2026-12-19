// Pass the same empty scratch directory to a writer and fresh reader processes.
// The reader does not generate the input or decode any views before the timer.
import 'dart:convert';
import 'dart:io';
import 'package:deltasync/deltasync.dart';
import 'package:deltasync/deltasync_io.dart';
import 'ram.dart' show size, cursor, replay, status, verify;

Future<void> main(List<String> args) async {
  final dir = Directory(args.last);
  final cache = ViewCache(FileSnapshotStore(dir), scope: 'initial-benchmark');
  final uri = Uri.parse('wss://benchmark.invalid/items');
  if (args.length == 2 && args.first == '--prepare') {
    verify(await dir.list().isEmpty);
    final view = DeltaView.decode(jsonEncode({
      'v': 1,
      'cursor': cursor(0),
      'rows': [
        for (var i = 1; i <= size; i++) {'id': '$i', 'priority': i, 'status': 0}
      ]
    }));
    await cache.save(uri, view);
    final file = await dir.list().single as File;
    verify((await file.readAsLines()).length == 3);
    print(jsonEncode({'rows': size, 'bytes': await file.length()}));
    return;
  }
  if (args.length != 1) throw ArgumentError('Expected [--prepare] directory');
  final clock = Stopwatch()..start();
  final view = (await cache.load(uri))!;
  clock.stop();
  final load = clock.elapsedMicroseconds;
  final probe = replay(0, [status(size - 1, 1)]);
  clock
    ..reset()
    ..start();
  final next = DeltaView.decode(probe, previous: view);
  clock.stop();
  verify(view.rows.length == size &&
      !view.live &&
      view.hello == jsonEncode({'v': 1, 'cursor': cursor(0)}));
  verify(next.revision == 1 && next.rows.last['status'] == 1);
  for (var i = 0; i < size; i++) {
    final row = view.rows[i];
    verify(row['id'] == '${i + 1}' &&
        row['priority'] == i + 1 &&
        row['status'] == 0);
  }
  print(jsonEncode({
    'rows': size,
    'load_us': load,
    'first_edit_us': clock.elapsedMicroseconds
  }));
}
