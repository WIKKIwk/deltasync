import 'dart:convert';
import 'dart:io';
import 'package:deltasync/deltasync.dart';
import 'package:deltasync/deltasync_io.dart';
import 'package:test/test.dart';

// Force the Apple layout in CI regardless of the host filesystem.
class _Files extends FileSnapshotStore {
  _Files(super.directory);
  @override
  int get journalAlignment => 16384;
}

final uri = Uri.parse('wss://example.org/orders');

DeltaView initial() => DeltaView.decode(jsonEncode({
      'v': 1,
      'cursor': {
        'epoch': [1, 2, 3, 4],
        'rev': 0
      },
      'rows': [
        {'id': 'a', 'name': '😀' * (16384 * 8 - 80)},
        {'id': 'b', 'name': 'ўзбек'}
      ]
    }));

DeltaView update(DeltaView view) => DeltaView.decode(
    jsonEncode({
      'v': 1,
      'cursor': {...view.cursor, 'rev': view.revision + 1},
      'base': view.revision,
      'changes': [
        {
          'set': {
            'b': {'status': view.revision + 1, 'note': '😀' * 100}
          }
        }
      ]
    }),
    previous: view);

void main() {
  late Directory dir;
  setUp(() async {
    dir = await Directory.systemTemp.createTemp('ds-segments-');
  });
  tearDown(() => dir.delete(recursive: true));
  ViewCache open([String scope = 'one']) =>
      ViewCache(_Files(dir), scope: scope);
  Future<List<File>> parts() async {
    final folder =
        await dir.list().where((f) => f is Directory).single as Directory;
    final files = await folder.list().cast<File>().toList();
    int offset(File f) => int.parse(f.uri.pathSegments.last);
    return files..sort((a, b) => offset(a).compareTo(offset(b)));
  }

  Future<DeltaView> seed() async {
    final cache = open();
    var view = initial();
    await cache.save(uri, view);
    for (var i = 0; i < 25; i++) {
      view = update(view);
      await cache.save(uri, view);
    }
    return view;
  }

  test(
      'a fresh instance resumes segmented UTF-8 writes and logout isolates scopes',
      () async {
    final latest = await seed();
    expect((await parts()).length, greaterThan(2));
    final cache = open();
    final restored = (await cache.load(uri))!;
    expect(restored.encode(), latest.encode());
    expect(restored.live, isFalse);
    final next = update(restored);
    await cache.save(uri, next);
    expect((await open().load(uri))!.encode(), next.encode());
    await open('two').save(uri, initial());
    await DeltaSync(uri, cache: open()).close(clearCache: true);
    expect(await dir.list().length, 1);
    expect(await open().load(uri), isNull);
    expect(await open('two').load(uri), isNotNull);
  });

  test(
      'a missing middle segment stops replay and the next save retires all parts',
      () async {
    await seed();
    final files = await parts();
    final base = await dir.list().where((f) => f is File).single as File;
    final verified = (await base.readAsLines()).length -
        3 +
        (await files.first.readAsLines()).length -
        1;
    await files[1].delete();
    final cache = open();
    final valid = (await cache.load(uri))!;
    expect(valid.revision, verified);
    expect(valid.rows.last['status'], verified);
    final next = update(valid);
    await cache.save(uri, next);
    expect(await dir.list().length, 1);
    expect((await open().load(uri))!.encode(), next.encode());
  });

  test('truncated last segment discards only the incomplete batch', () async {
    final latest = await seed();
    final last = (await parts()).last;
    final bytes = await last.readAsBytes();
    await last.writeAsBytes(bytes.take(bytes.length - 6).toList(), flush: true);
    final restored = (await open().load(uri))!;
    expect(restored.revision, latest.revision - 1);
    expect(restored.rows.last['status'], restored.revision);
    await open().clear(uri);
    expect(await dir.list().isEmpty, isTrue);
  });

  test(
      'offsets are checked across rollovers and the final segment grows at the cap',
      () async {
    final key = 'a' * 64;
    final writer = _Files(dir);
    final stale = _Files(dir);
    final base = 'a' * (16384 + 4096);
    final chunk = 'x' * 4096;
    await writer.write(key, base);
    expect(await stale.read(key), base);
    await writer.append(key, chunk, base.length);
    await expectLater(stale.append(key, 'bad', base.length), throwsStateError);
    for (var i = 1; i < 130; i++) {
      await writer.append(key, chunk, base.length + i * chunk.length);
    }
    expect(await parts(), hasLength(128));
    expect(await _Files(dir).read(key), base + chunk * 130);
    await _Files(dir).append(key, 'ok', base.length + 130 * chunk.length);
    expect(await writer.read(key), '$base${chunk * 130}ok');
    await writer.write(key, 'replaced');
    expect(await dir.list().length, 1);
    expect(await _Files(dir).read(key), 'replaced');
    await writer.remove(key);
    expect(await dir.list().isEmpty, isTrue);
  });
}
