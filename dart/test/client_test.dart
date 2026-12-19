import 'dart:async';
import 'dart:convert';
import 'dart:io';
import 'package:deltasync/deltasync.dart';
import 'package:deltasync/deltasync_io.dart';
import 'package:stream_channel/stream_channel.dart';
import 'package:test/test.dart';

class _ControlledFiles extends FileSnapshotStore {
  _ControlledFiles(super.directory);
  final denied = FileSystemException('removal denied');
  bool failDelete = false;
  bool failWrite = false;
  final writing = Completer<void>();
  final resume = Completer<void>();

  @override
  Future<void> remove(String key) async {
    if (failDelete) throw denied;
    await super.remove(key);
  }

  @override
  Future<void> write(String key, String value) async {
    if (failWrite) throw StateError('read only');
    await super.write(key, value);
  }

  @override
  Future<void> append(String key, String value, int expectedBytes) async {
    writing.complete();
    await resume.future;
    await super.append(key, value, expectedBytes);
  }
}

void main() {
  final lines = File('test/frames.jsonl').readAsLinesSync();
  final url = Uri.parse('wss://example.org/parcels');
  test(
      'logout reports failed deletion, invalidates old data, and can be retried',
      () async {
    final dir = await Directory.systemTemp.createTemp('ds-logout-');
    addTearDown(() => dir.delete(recursive: true));
    final store = _ControlledFiles(dir);
    final cache = ViewCache(store, scope: 'alice');
    final bob = ViewCache(store, scope: 'bob');
    final initial = DeltaView.decode(lines.first);
    await cache.save(url, initial);
    final alice = await dir.list().single;
    await File('${alice.path}.pending').writeAsString('interrupted checkpoint');
    await bob.save(url, initial);
    final errors = <Object>[];
    final socket = StreamChannelController<dynamic>();
    final client = DeltaSync(url,
        cache: cache, onError: errors.add, connect: (_) => socket.foreign);
    final observer = StreamIterator(client.watch());
    expect(await observer.moveNext(), isTrue);
    expect(client.current, isNotNull);
    store.failDelete = true;
    await expectLater(
        client.close(clearCache: true), throwsA(same(store.denied)));
    expect(errors, [store.denied]);
    expect(client.current, isNull);
    expect(await observer.moveNext(), isFalse);
    expect(await client.watch().isEmpty, isTrue);
    expect(await ViewCache(store, scope: 'alice').load(url), isNull);
    store.failDelete = false;
    await client.close(clearCache: true);
    await client.close(clearCache: true);
    expect(await dir.list().length, 1);
    expect((await bob.load(url))!.rows, initial.rows);
  });

  test(
      'read-only storage cannot silently pass logout without an error callback',
      () async {
    final dir = await Directory.systemTemp.createTemp('ds-readonly-');
    addTearDown(() => dir.delete(recursive: true));
    final store = _ControlledFiles(dir);
    final cache = ViewCache(store, scope: 'alice');
    await cache.save(url, DeltaView.decode(lines.first));
    store
      ..failWrite = true
      ..failDelete = true;
    final client = DeltaSync(url, cache: cache);
    await expectLater(
        client.close(clearCache: true), throwsA(same(store.denied)));
    expect(await cache.load(url), isNull);
    expect(await dir.list().length, 1);
    store
      ..failWrite = false
      ..failDelete = false;
    await client.close(clearCache: true);
    expect(await dir.list().isEmpty, isTrue);
  });

  test('logout waits behind a slow append and discards the pending view',
      () async {
    final dir = await Directory.systemTemp.createTemp('ds-slow-');
    addTearDown(() => dir.delete(recursive: true));
    final files = _ControlledFiles(dir);
    final cache = ViewCache(files, scope: 'alice');
    await cache.save(url, DeltaView.decode(lines.first));
    final socket = StreamChannelController<dynamic>();
    final client = DeltaSync(url, cache: cache, connect: (_) => socket.foreign);
    final observer = StreamIterator(client.watch());
    expect(await observer.moveNext(), isTrue);
    await socket.local.stream.first;
    socket.local.sink.add(lines[1]);
    expect(await observer.moveNext(), isTrue);
    await files.writing.future;
    socket.local.sink.add(lines.last);
    expect(await observer.moveNext(), isTrue);
    final closing = client.close(clearCache: true);
    expect(client.current, isNull);
    expect(await dir.list().length, 1);
    files.resume.complete();
    await closing;
    expect(await observer.moveNext(), isFalse);
    expect(await dir.list().isEmpty, isTrue);
    expect(await cache.load(url), isNull);
  });

  test(
      'a warm listener and a second observer share one connection and resume correctly',
      () async {
    final connections = <StreamChannelController<dynamic>>[];
    final hellos = <Map>[];
    final client = DeltaSync(url,
        retryDelay: (_) => Duration.zero,
        connect: (_) {
          final socket = StreamChannelController<dynamic>();
          connections.add(socket);
          socket.local.stream.listen((m) {
            hellos.add(jsonDecode(m as String));
            socket.local.sink.add(lines[hellos.length - 1]);
          });
          return socket.foreign;
        });
    addTearDown(client.close);
    final observer = StreamIterator(client.watch());
    expect(await observer.moveNext(), isTrue);
    final first = observer.current;
    expect(first.live, isTrue);
    expect(await client.watch().first, same(first));
    expect(connections, hasLength(1));
    await connections.first.local.sink.close();
    expect(await observer.moveNext(), isTrue);
    expect(observer.current.live, isFalse);
    expect(await observer.moveNext(), isTrue);
    expect(hellos.last['cursor'], first.cursor);
    expect(observer.current.rows, DeltaView.decode(lines.last).rows);
    connections.last.local.sink
        .add(lines[1]); // duplicate replay has stale base
    expect(await observer.moveNext(), isTrue);
    expect(observer.current.live, isFalse);
    expect(await observer.moveNext(), isTrue);
    expect(hellos.last.containsKey('cursor'), isFalse);
    expect(observer.current.live, isTrue);
    await observer.cancel();
    expect(client.current!.live, isFalse);
  });
  test('restart shows disk data before confirmation and logout erases it',
      () async {
    final dir = await Directory.systemTemp.createTemp('ds-watch-');
    addTearDown(() => dir.delete(recursive: true));
    final cache = ViewCache(FileSnapshotStore(dir), scope: 'account-1');
    await cache.save(url, DeltaView.decode(lines.first));
    final socket = StreamChannelController<dynamic>();
    final client = DeltaSync(url, cache: cache, connect: (_) => socket.foreign);
    final observer = StreamIterator(client.watch());
    expect(await observer.moveNext(), isTrue);
    expect(observer.current.live, isFalse);
    final hello = jsonDecode(await socket.local.stream.first);
    expect(hello['cursor'], observer.current.cursor);
    socket.local.sink.add(lines[1]);
    expect(await observer.moveNext(), isTrue);
    expect(observer.current.live, isTrue);
    await client.close(clearCache: true);
    expect(await observer.moveNext(), isFalse);
    expect(await cache.load(url), isNull);
  });
}
