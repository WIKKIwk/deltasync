import 'dart:async';
import 'dart:convert';
import 'dart:io';
import 'package:deltasync/deltasync.dart';
import 'package:stream_channel/stream_channel.dart';
import 'package:test/test.dart';

class Store implements SnapshotStore {
  final data = <String, String>{};
  @override
  Future<String?> read(String key) async => data[key];
  @override
  Future<void> write(String key, String value) async {
    data[key] = value;
  }

  @override
  Future<void> remove(String key) async {
    data.remove(key);
  }
}

class Peer {
  final pipe = StreamChannelController<dynamic>();
  late final messages = StreamIterator(pipe.local.stream);
  Future<Map> command() async {
    expect(
        await messages.moveNext().timeout(const Duration(seconds: 2)), isTrue);
    return jsonDecode(messages.current as String) as Map;
  }

  void send(Object? id, Object frame) => pipe.local.sink
      .add('$id\n${frame is String ? frame : jsonEncode(frame)}');
}

Map snapshot(int n) => {
      'v': 1,
      'cursor': {
        'epoch': [0, 0, 0, n],
        'rev': 0
      },
      'rows': [
        {'id': 'x', 'value': n}
      ]
    };
Map update(int n) => {
      'v': 1,
      'cursor': {
        'epoch': [0, 0, 0, n],
        'rev': 1
      },
      'base': 0,
      'changes': [
        {
          'set': {
            'x': {'value': 42}
          }
        }
      ]
    };
Future<DeltaView> next(StreamIterator<DeltaView> iter) async {
  expect(await iter.moveNext().timeout(const Duration(seconds: 2)), isTrue);
  return iter.current;
}

void main() {
  final url = Uri.parse('ws://example.org/views');
  test(
      'one transport, shared listeners, stale replies and independent cancellation',
      () async {
    final peer = Peer();
    int starts = 0;
    final w = DeltaWindows(url, connect: (_) {
      starts++;
      return peer.pipe.foreign;
    });
    addTearDown(w.close);
    final a = StreamIterator(w.watch('a'));
    final b = StreamIterator(w.watch('b'));
    final va = next(a);
    final vb = next(b);
    final left = await peer.command(), right = await peer.command();
    expect(starts, 1);
    expect([left['window'], right['window']], ['a', 'b']);
    peer.send(right['id'], snapshot(2));
    peer.send(left['id'], snapshot(1));
    expect((await va).rows.first['value'], 1);
    expect((await vb).rows.first['value'], 2);
    final other = StreamIterator(w.watch('a'));
    expect((await next(other)).live, true);
    await a.cancel();
    await other.cancel();
    expect(await peer.command(), {'v': 1, 'op': 'close', 'id': left['id']});
    final again = StreamIterator(w.watch('a'));
    expect((await next(again)).live, false);
    final resumed = await peer.command();
    expect(resumed['cursor'], snapshot(1)['cursor']);
    peer.send(left['id'], snapshot(9));
    peer.send(resumed['id'], update(1));
    peer.send(right['id'], update(2));
    expect((await next(again)).revision, 1);
    expect((await next(b)).revision, 1);
    expect(starts, 1);
    await b.cancel();
    await again.cancel();
    expect((await peer.command())['id'], right['id']);
    expect(await peer.messages.moveNext().timeout(const Duration(seconds: 2)),
        false);
  });
  test(
      'denial is terminal only for that name and reconnect carries the surviving cursor',
      () async {
    final peer = Peer(), retry = Peer();
    int count = 0;
    final w = DeltaWindows(url,
        connect: (_) => [peer, retry][count++].pipe.foreign,
        retryDelay: (_) => Duration.zero);
    addTearDown(w.close);
    final a = StreamIterator(w.watch('a'));
    final b = StreamIterator(w.watch('b'));
    final denied = expectLater(
        a.moveNext(),
        throwsA(isA<DeltaWindowError>()
            .having((e) => e.code, 'code', DeltaWindowErrorCode.denied)
            .having((e) => e.message, 'message', 'DeltaSync window denied')));
    final vb = next(b);
    final left = await peer.command(), right = await peer.command();
    peer.send(left['id'], '!denied');
    peer.send(right['id'], snapshot(2));
    await denied;
    expect((await vb).live, true);
    expect(await w.watch('a').isEmpty, true);
    await peer.pipe.local.sink.close();
    expect((await next(b)).live, false);
    final open = await retry.command();
    expect(open['window'], 'b');
    expect(open['cursor'], snapshot(2)['cursor']);
    retry.send(open['id'], update(2));
    expect((await next(b)).rows.first['value'], 42);
    expect(count, 2);
  });
  for (final (reply, code) in [
    ('!busy', DeltaWindowErrorCode.busy),
    ('!unavailable', DeltaWindowErrorCode.unavailable),
    ('!future', DeltaWindowErrorCode.unknown),
  ]) {
    test('$reply reports a typed StateError and still retries', () async {
      final peers = [Peer(), Peer()];
      var attempts = 0;
      final error = Completer<Object>();
      final windows = DeltaWindows(url,
          connect: (_) => peers[attempts++].pipe.foreign,
          retryDelay: (_) => Duration.zero,
          onError: (name, value) {
            expect(name, 'orders');
            error.complete(value);
          });
      addTearDown(windows.close);
      final view = windows.watch('orders').first;
      final request = await peers.first.command();
      peers.first.send(request['id'], reply);
      final failure = await error.future;
      expect(failure, isA<StateError>());
      expect((failure as DeltaWindowError).code, code);
      expect(failure.message, 'Window $reply');
      final retry = await peers.last.command();
      peers.last.send(retry['id'], snapshot(1));
      expect((await view).live, isTrue);
      expect(attempts, 2);
    }, timeout: const Timeout(Duration(seconds: 8)));
  }

  test('denial clears only the restored window in the selected grant scope',
      () async {
    final store = Store();
    DeltaWindows open(Peer peer, String scope, String ticket) =>
        DeltaWindows(url.replace(queryParameters: {'ticket': ticket}),
            cache: ViewCache(store, scope: scope),
            connect: (_) => peer.pipe.foreign);

    // Two permission sets share the same endpoint, window names and store.
    const scopes = ['tenant-a/user/reader', 'tenant-a/user/manager'];
    for (final (index, scope) in scopes.indexed) {
      final peer = Peer();
      final client = open(peer, scope, 'initial');
      for (final name in ['orders', 'stock']) {
        final view = next(StreamIterator(client.watch(name)));
        final cmd = await peer.command();
        expect(cmd['window'], name);
        expect(cmd.containsKey('cursor'), isFalse);
        peer.send(cmd['id'], snapshot(index + 1));
        expect((await view).live, isTrue);
      }
      await client.close();
    }
    expect(store.data, hasLength(4));
    final before = Map.of(store.data);
    final peer = Peer();
    final client = open(peer, scopes.last, 'rotated');
    final orders = StreamIterator(client.watch('orders'));
    final cached = await next(orders);
    expect(cached.live, isFalse);
    expect(cached.rows.single['value'], 2);
    final cmd = await peer.command();
    expect(cmd['cursor'], cached.cursor);
    final denied = expectLater(orders.moveNext(), throwsStateError);
    peer.send(cmd['id'], '!denied');
    await denied;
    expect(client.current('orders'), isNull);
    await client.close();
    expect(store.data, hasLength(3));
    for (final entry in store.data.entries) {
      expect(entry.value, before[entry.key]);
    }

    // A fresh session cannot resume the denied view. Its sibling is intact.
    final retry = Peer();
    final reopened = open(retry, scopes.last, 'fresh');
    final pending = StreamIterator(reopened.watch('orders'));
    final fresh = next(pending);
    final hello = await retry.command();
    expect(hello.containsKey('cursor'), isFalse);
    retry.send(hello['id'], snapshot(3));
    expect((await fresh).live, isTrue);
    final sibling = await next(StreamIterator(reopened.watch('stock')));
    expect((await retry.command())['cursor'], sibling.cursor);
    expect(sibling.live, isFalse);
    expect(sibling.rows.single['value'], 2);
    await reopened.close(clearCache: true);
    expect(store.data, hasLength(2));
    final readerPeer = Peer();
    final reader = open(readerPeer, scopes.first, 'new');
    for (final name in ['orders', 'stock']) {
      final retained = await next(StreamIterator(reader.watch(name)));
      expect(retained.live, isFalse);
      expect(retained.rows.single['value'], 1);
      expect((await readerPeer.command())['cursor'], retained.cursor);
    }
    await reader.close(clearCache: true);
    expect(store.data, isEmpty);
  }, timeout: const Timeout(Duration(seconds: 8)));

  test('policy close revokes the entire scope including detached views',
      () async {
    final server = await HttpServer.bind(InternetAddress.loopbackIPv4, 0);
    final requests = StreamIterator(server);
    final store = Store();
    final w = DeltaWindows(Uri.parse('ws://127.0.0.1:${server.port}/windows'),
        cache: ViewCache(store, scope: 'alice'));
    addTearDown(() async {
      await w.close();
      await requests.cancel();
      await server.close(force: true);
    });
    final a = StreamIterator(w.watch('a')), b = StreamIterator(w.watch('b'));
    final first = Future.wait([next(a), next(b)]);
    expect(await requests.moveNext(), isTrue);
    final socket = await WebSocketTransformer.upgrade(requests.current);
    final messages = StreamIterator(socket);
    for (var i = 1; i <= 2; i++) {
      expect(await messages.moveNext(), isTrue);
      final cmd = jsonDecode(messages.current as String);
      socket.add('${cmd["id"]}\n${jsonEncode(snapshot(i))}');
    }
    await first;
    await a.cancel();
    expect(await messages.moveNext(), isTrue);
    expect(jsonDecode(messages.current as String)['op'], 'close');
    expect(w.current('a'), isNotNull);
    expect(store.data, isNotEmpty);
    final denied = expectLater(b.moveNext(), throwsStateError);
    final drained = messages.moveNext();
    await socket.close(WebSocketStatus.policyViolation);
    await denied;
    expect(await drained, isFalse);
    expect(w.current('a'), isNull);
    expect(w.current('b'), isNull);
    expect(await w.watch('new').isEmpty, isTrue);
    await w.close(); // Wait for the automatic cleanup without clearing again.
    expect(store.data, isEmpty);
  }, timeout: const Timeout(Duration(seconds: 8)));

  test('window caches survive restart independently and are cleared together',
      () async {
    final store = Store();
    for (final restore in [false, true]) {
      final peer = Peer();
      final w = DeltaWindows(url,
          cache: ViewCache(store, scope: 'alice'),
          connect: (_) => peer.pipe.foreign);
      for (final n in [1, 2]) {
        final it = StreamIterator(w.watch('w$n'));
        final view = next(it);
        final cmd = await peer.command();
        if (restore) {
          expect((await view).live, false);
          expect(w.current('w$n')!.rows.first['value'], n);
          expect(cmd['cursor'], snapshot(n)['cursor']);
        } else {
          peer.send(cmd['id'], snapshot(n));
          expect((await view).live, true);
        }
      }
      await w.close(clearCache: restore);
      expect(store.data.length, restore ? 0 : 2);
    }
  });
  test(
      'one broken connection reopens both cursors, a bad delta retries only its own view',
      () async {
    final peers = [Peer(), Peer()];
    int opens = 0;
    final w = DeltaWindows(url,
        connect: (_) => peers[opens++].pipe.foreign,
        retryDelay: (_) => Duration.zero);
    addTearDown(w.close);
    final a = StreamIterator(w.watch('a')), b = StreamIterator(w.watch('b'));
    final first = next(a), second = next(b);
    final p = peers.first;
    p.send((await p.command())['id'], snapshot(1));
    p.send((await p.command())['id'], snapshot(2));
    await first;
    await second;
    await p.pipe.local.sink.close();
    expect((await next(a)).live, false);
    expect((await next(b)).live, false);
    final q = peers.last;
    final requests = [await q.command(), await q.command()];
    final left = requests.singleWhere((m) => m['window'] == 'a');
    final right = requests.singleWhere((m) => m['window'] == 'b');
    expect(left['cursor'], snapshot(1)['cursor']);
    expect(right['cursor'], snapshot(2)['cursor']);
    q.send(left['id'], update(2));
    q.send(right['id'], update(2));
    expect((await next(b)).revision, 1);
    expect((await q.command())['op'], 'close');
    final again = await q.command();
    expect(again['window'], 'a');
    expect(again.containsKey('cursor'), false);
    q.send(again['id'], snapshot(3));
    expect((await next(a)).rows.first['value'], 3);
    expect(w.current('b')!.live, true);
    expect(opens, 2);
  });
}
