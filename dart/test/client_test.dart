import 'dart:async';
import 'dart:convert';
import 'dart:io';
import 'package:deltasync/deltasync.dart';
import 'package:deltasync/deltasync_io.dart';
import 'package:stream_channel/stream_channel.dart';
import 'package:test/test.dart';

void main() {
  final lines = File('test/frames.jsonl').readAsLinesSync();
  final url = Uri.parse('wss://example.org/parcels');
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
