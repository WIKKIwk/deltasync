// Runs unchanged with either generation of the Dart client and parcels server.
import 'dart:async';
import 'dart:io';
import 'package:deltasync/deltasync.dart';
import 'package:deltasync/deltasync_io.dart';
import 'package:test/test.dart';
import 'server.dart';

void main() {
  test('single feed restores a snapshot, resumes and receives a live change',
      () async {
    final endpoint = await startParcels();
    final dir = await Directory.systemTemp.createTemp('ds-compat-');
    addTearDown(() => dir.delete(recursive: true));
    DeltaSync open() {
      final client = DeltaSync(endpoint,
          cache: ViewCache(FileSnapshotStore(dir), scope: 'orders'));
      addTearDown(client.close);
      return client;
    }

    final first = open();
    final snapshot = await first.watch().first;
    expect(snapshot.live, isTrue);
    expect(snapshot.rows, hasLength(20));
    await first.close();

    final second = open();
    final views = StreamIterator(second.watch());
    expect(await views.moveNext(), isTrue);
    expect(views.current.live, isFalse);
    expect(views.current.cursor, snapshot.cursor);
    expect(await views.moveNext(), isTrue);
    expect(views.current.live, isTrue);
    expect(views.current.cursor['epoch'], snapshot.cursor['epoch']);
    final revision = views.current.revision;
    expect(await views.moveNext(), isTrue);
    expect(views.current.revision, greaterThan(revision));
    expect(views.current.rows, hasLength(20));
    await views.cancel();
    await second.close(clearCache: true);
    expect(await dir.list().isEmpty, isTrue);
  }, timeout: const Timeout(Duration(seconds: 20)));
}
