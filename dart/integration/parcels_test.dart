import 'dart:async';
import 'dart:convert';
import 'dart:io';

import 'package:deltasync/deltasync.dart';
import 'package:deltasync/deltasync_io.dart';
import 'package:test/test.dart';

void main() {
  test('Axum to Dart: single route, isolated windows, restart and logout',
      () async {
    final dir = await Directory.systemTemp.createTemp('deltasync-parcels-');
    addTearDown(() => dir.delete(recursive: true));
    final server = await Process.start(
        Platform.environment['DELTASYNC_PARCELS_BIN'] ??
            '../target/debug/examples/parcels',
        ['0']);
    addTearDown(() async {
      server.kill();
      await server.exitCode;
    });
    server.stderr.transform(utf8.decoder).listen(stderr.write);
    final start = await server.stdout
        .transform(utf8.decoder)
        .transform(const LineSplitter())
        .first;
    final endpoint = Uri.parse(start.substring('Demo: '.length));
    expect(endpoint.host, '127.0.0.1');
    final single = DeltaSync(endpoint);
    addTearDown(single.close);
    expect((await single.watch().first).rows, hasLength(20));
    await single.close();

    DeltaWindows open() {
      final client = DeltaWindows(endpoint.resolve('/windows'),
          cache: ViewCache(FileSnapshotStore(dir), scope: 'test'));
      addTearDown(client.close);
      return client;
    }

    final first = open();
    final initial = await Future.wait([
      first.watch('parcels').first,
      first.watch('depots').first,
    ]);
    expect(initial.every((v) => v.live), isTrue);
    expect(initial.first.rows, hasLength(20));
    expect(initial.last.rows.single['id'], 'central');
    await first.close();

    final second = open();
    final parcels = StreamIterator(second.watch('parcels'));
    final depots = StreamIterator(second.watch('depots'));
    for (final live in [false, true]) {
      expect(await Future.wait([parcels.moveNext(), depots.moveNext()]),
          [true, true]);
      expect(parcels.current.live, live);
      expect(depots.current.live, live);
      expect(depots.current.cursor, initial.last.cursor);
      if (!live) expect(parcels.current.cursor, initial.first.cursor);
    }
    await expectLater(second.watch('unknown').first, throwsStateError);
    final revision = parcels.current.revision;
    expect(await parcels.moveNext(), isTrue);
    expect(parcels.current.live, isTrue);
    expect(parcels.current.revision, greaterThan(revision));
    expect(second.current('depots')!.live, isTrue);
    expect(second.current('depots')!.cursor, initial.last.cursor);
    await parcels.cancel();
    await depots.cancel();
    await second.close(clearCache: true);
    expect(await dir.list(recursive: true).where((e) => e is File).isEmpty,
        isTrue);
  }, timeout: const Timeout(Duration(seconds: 20)));
}
