import 'dart:convert';
import 'dart:io';
import 'package:crypto/crypto.dart';
import 'package:deltasync/deltasync.dart';
import 'package:deltasync/deltasync_io.dart';
import 'package:test/test.dart';

// Exercise the page boundary on every test platform, including Linux CI.
class _AlignedFiles extends FileSnapshotStore {
  _AlignedFiles(super.directory);
  @override
  int get journalAlignment => 16384;
}

void main() {
  test('aligned UTF-8 checkpoint reopens and appends only the new delta',
      () async {
    final dir = await Directory.systemTemp.createTemp('ds-align-');
    addTearDown(() => dir.delete(recursive: true));
    final uri = Uri.parse('wss://example.org/items');
    final files = _AlignedFiles(dir);
    final page = files.journalAlignment;
    ViewCache open([int limit = 1024 * 1024]) =>
        ViewCache(files, scope: 'tenant', maxBytes: limit);
    final view = DeltaView.decode(jsonEncode({
      'v': 1,
      'cursor': {
        'epoch': [1, 2, 3, 4],
        'rev': 0
      },
      'rows': [
        {'id': 'bir', 'note': '😀' * (page * 8 - 80), 'status': 0},
        {'id': 'ikki', 'note': 'salom', 'status': 1}
      ]
    }));
    await open().save(uri, view);
    final file = await dir.list().single as File;
    final base = await file.readAsString();
    final raw = base.trimRight();
    final minimum = utf8.encode(raw).length;
    expect(base.length, greaterThan(raw.length));
    expect(await file.length(), 32 * page);
    expect(base.length - raw.length, lessThanOrEqualTo(minimum ~/ 100));
    final cache = open();
    final restored = (await cache.load(uri))!;
    expect(restored.encode(), view.encode());
    final next = DeltaView.decode(
        jsonEncode({
          'v': 1,
          'base': 0,
          'cursor': {...view.cursor, 'rev': 1},
          'changes': [
            {
              'set': {
                'bir': {'status': 2}
              }
            }
          ]
        }),
        previous: restored);
    await cache.save(uri, next);
    expect(await file.readAsString(), startsWith('$base\n'));
    expect(await file.length(), lessThan(32 * page + 300));
    expect((await open().load(uri))!.encode(), next.encode());

    // Padding is included in the digest. It must not cause eviction or
    // consume the last bytes reserved for deltas on a tight budget.
    await file.writeAsString(raw);
    expect(await open().load(uri), isNull);
    final capped = open(minimum + 500);
    await capped.save(uri, view);
    expect(await file.length(), minimum);
    expect((await capped.load(uri))!.encode(), view.encode());
    await open(minimum - 1).save(uri, view);
    expect(await dir.list().isEmpty, isTrue);
  });

  test('small files are not padded to an entire page', () async {
    final dir = await Directory.systemTemp.createTemp('ds-small-');
    addTearDown(() => dir.delete(recursive: true));
    final view =
        DeltaView.decode(File('test/frames.jsonl').readAsLinesSync().first);
    final cache = ViewCache(_AlignedFiles(dir), scope: 'small');
    await cache.save(Uri.parse('wss://example.org/items'), view);
    final file = await dir.list().single as File;
    expect((await file.readAsString()).endsWith(']'), isTrue);
  });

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

  test('old hex journal resumes with new records and stops at a corrupt suffix',
      () async {
    final dir = await Directory.systemTemp.createTemp('ds-hex-');
    addTearDown(() => dir.delete(recursive: true));
    final uri = Uri.parse('wss://example.org/orders');
    ViewCache open() => ViewCache(FileSnapshotStore(dir), scope: 'tenant');
    final lines = File('test/frames.jsonl').readAsLinesSync();
    await open().save(uri, DeltaView.decode(lines.first));
    final file = await dir.list().single as File;
    final base = await file.readAsString();
    final previous = base.split('\n')[1];
    final time = DateTime.now().millisecondsSinceEpoch;
    final payload = jsonEncode([lines[1]]);
    final digest = sha256.convert(utf8.encode('$previous\n$time\n$payload'));
    final legacy = '$base\n$time:$digest:$payload';
    await file.writeAsString(legacy);
    final cache = open();
    final verified = (await cache.load(uri))!;
    expect(verified.rows, DeltaView.decode(lines.last).rows);
    final next = DeltaView.decode(
        jsonEncode({
          'v': 1,
          'cursor': {...verified.cursor, 'rev': verified.revision + 1},
          'base': verified.revision,
          'changes': [
            {
              'set': {
                'parcel-0': {'status': 'updated'}
              }
            }
          ]
        }),
        previous: verified);
    await cache.save(uri, next);
    final mixed = await file.readAsString();
    expect(mixed, startsWith('$legacy\n'));
    final hash = mixed.split('\n').last.split(':')[1];
    expect(base64Decode(hash), hasLength(32));
    expect((await open().load(uri))!.encode(), next.encode());
    await file.writeAsString(mixed.replaceFirst('updated', 'altered'));
    expect((await open().load(uri))!.encode(), verified.encode());
    await file.writeAsString(mixed.replaceFirst(hash, 'short'));
    expect((await open().load(uri))!.encode(), verified.encode());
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
