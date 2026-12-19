import 'dart:convert';
import 'dart:io';
import 'package:crypto/crypto.dart';
import 'package:deltasync/deltasync.dart';
import 'package:deltasync/deltasync_io.dart';
import 'package:test/test.dart';

void main() {
  test(
      'legacy checkpoint, mixed replay, ACK and torn UTF-8 suffix recover atomically',
      () async {
    final dir = await Directory.systemTemp.createTemp('ds-replay-');
    addTearDown(() => dir.delete(recursive: true));
    final uri = Uri.parse('wss://example.org/items');
    ViewCache open() => ViewCache(FileSnapshotStore(dir), scope: 'tenant');
    final lines = File('test/frames.jsonl').readAsLinesSync();
    await open().save(uri, DeltaView.decode(lines.first));
    final file = await dir.list().single as File;
    // Recreate a pre-block file with its original digest and scoped key.
    final key = file.uri.pathSegments.last.split('.').first;
    final stamp = DateTime.now().millisecondsSinceEpoch;
    final old = DeltaView.decode(lines.first).encode();
    final digest = sha256.convert(utf8.encode('$key\n$stamp\n$old'));
    final base = '$stamp\n$digest\n$old';
    await file.writeAsString(base);
    expect(base.split('\n'), hasLength(3));
    final cache = open();
    final first = await cache.load(uri);
    final replay = DeltaView.decode(lines[1], previous: first);
    await cache.save(uri, replay);
    final journal = await file.readAsString();
    expect(journal, startsWith(base));
    expect(journal.length - base.length, lessThan(1000));
    final resume = open();
    final restored = (await resume.load(uri))!;
    expect(restored.rows, DeltaView.decode(lines.last).rows);
    expect(restored.live, isFalse);
    final ack = DeltaView.decode(
        jsonEncode({
          'v': 1,
          'base': restored.revision,
          'cursor': restored.cursor,
          'changes': []
        }),
        previous: restored);
    await resume.save(uri, ack);
    expect(await file.readAsString(), startsWith(journal));
    await file.writeAsBytes([10, 48, 58, 240, 159], mode: FileMode.append);
    final recovery = open();
    final valid = await recovery.load(uri);
    expect(valid!.encode(), replay.encode());
    await recovery.save(
        uri,
        DeltaView.decode(
            jsonEncode({
              'v': 1,
              'base': valid.revision,
              'cursor': valid.cursor,
              'changes': []
            }),
            previous: valid));
    expect((await file.readAsLines()), hasLength(3));
    expect((await open().load(uri))!.encode(), replay.encode());
    await file.writeAsString(journal.replaceFirst('sent', 'fake'));
    expect((await open().load(uri))!.encode(), first!.encode());
  });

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
