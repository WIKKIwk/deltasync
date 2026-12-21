// Started by examples/chaos/run.py while the load sockets stay connected.
import 'dart:async';
import 'dart:convert';
import 'dart:io';
import 'package:deltasync/deltasync.dart';
import 'package:deltasync/deltasync_io.dart';

void check(bool ok, String message) {
  if (!ok) throw StateError(message);
}

void verify(DeltaView view, Map expected) {
  final rows = expected['rows'] as List;
  check(jsonEncode(view.cursor) == jsonEncode(expected['cursor']), 'cursor');
  check(rows.length == 100000 && view.rows.length == rows.length, 'row count');
  var i = 0;
  for (final row in view.rows) {
    check(row['id'] == '${i + 1}' && row['status'] == rows[i], 'row $i');
    i++;
  }
}

Future<void> main(List<String> args) async {
  final uri = Uri.parse('ws://127.0.0.1:${int.parse(args.first)}/orders');
  final root = Directory(args.last);
  final dir = await root.createTemp('dart-cache-');
  ViewCache cache() => ViewCache(FileSnapshotStore(dir), scope: 'chaos');
  Future<Map> expected() async =>
      jsonDecode(await File('${root.path}/expected.json').readAsString())
          as Map;

  final initial = await expected();
  final seed = DeltaSync(uri, cache: cache());
  try {
    verify(await seed.watch().first, initial);
  } finally {
    await seed.close();
  }
  verify((await cache().load(uri))!, initial);
  final file = await dir.list().single as File;
  final bytes = await file.readAsBytes();
  // Damage just the digest. The checkpoint still contains valid JSON.
  final index = bytes.indexOf(10) + 1;
  check(index > 0, 'checkpoint header');
  bytes[index] = bytes[index] == 97 ? 98 : 97;
  await file.writeAsBytes(bytes, flush: true);
  check(await cache().load(uri) == null, 'damaged checkpoint accepted');

  final commands = StreamIterator(
      stdin.transform(utf8.decoder).transform(const LineSplitter()));
  final client = DeltaSync(uri, cache: cache());
  final views = StreamIterator(client.watch());
  Future<DeltaView> next() async {
    check(
        await views.moveNext().timeout(const Duration(seconds: 15)), 'closed');
    return views.current;
  }

  try {
    final fresh = await next();
    check(fresh.live, 'damaged cache displayed before snapshot');
    verify(fresh, initial);
    stdout.writeln('cache');
    // Wait for each fault to end and its final SQL-verified revision to
    // become available. The real client runs its default retry policy.
    for (final step in ['database', 'server']) {
      check(await commands.moveNext() && commands.current == step,
          'unexpected step');
      final target = await expected();
      check(!(await next()).live, 'missing disconnected state');
      while (true) {
        final view = await next();
        check(view.rows[76]['status'] == 1, 'uncommitted status leaked');
        if (view.live &&
            jsonEncode(view.cursor) == jsonEncode(target['cursor'])) {
          verify(view, target);
          break;
        }
      }
      if (step == 'database') stdout.writeln(step);
    }
  } finally {
    await commands.cancel();
    await views.cancel();
    await client.close(clearCache: true);
  }
  check(await dir.list().isEmpty, 'logout left files');
  stdout.writeln('server');
}
