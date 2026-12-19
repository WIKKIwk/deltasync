import 'dart:io';
import 'package:deltasync/deltasync.dart';
import 'package:deltasync/deltasync_io.dart';
import 'package:test/test.dart';

void main() {
  test('native append checks UTF-8 offsets and rejects a stale writer',
      () async {
    final dir = await Directory.systemTemp.createTemp('ds-append-');
    addTearDown(() => dir.delete(recursive: true));
    final store = FileSnapshotStore(dir);
    final key = 'a' * 64;
    await store.write(key, '😀');
    await store.append(key, 'ok', 4);
    await expectLater(store.append(key, 'oops', 4), throwsStateError);
    expect(await store.read(key), '😀ok');
  });

  test(
      'disk restores display-only rows, isolates users, rejects damage and clears',
      () async {
    final dir = await Directory.systemTemp.createTemp('ds-test-');
    addTearDown(() => dir.delete(recursive: true));
    ViewCache cache(String scope) =>
        ViewCache(FileSnapshotStore(dir), scope: scope);
    final uri = Uri.parse('wss://example.org/items?ticket=private');
    final view =
        DeltaView.decode(File('test/frames.jsonl').readAsLinesSync().first);
    await cache('alice').save(uri, view);
    final restored =
        await cache('alice').load(uri.replace(query: 'ticket=fresh'));
    expect(restored!.live, isFalse);
    expect(restored.rows, view.rows);
    expect(await cache('bob').load(uri), isNull);
    expect(await cache('alice').load(uri.replace(path: '/other')), isNull);
    expect(await cache('alice').load(uri.replace(query: 'page=2')), isNull);
    final file = await dir.list().single as File;
    await file.writeAsString(
        (await file.readAsString()).replaceFirst('queued', 'closed'));
    expect(await cache('alice').load(uri), isNull);
    await cache('alice').clear(uri);
    expect(await dir.list().isEmpty, isTrue);
  });
}
