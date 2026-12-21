import 'dart:async';
import 'dart:convert';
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
    final denied = expectLater(a.moveNext(), throwsStateError);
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
