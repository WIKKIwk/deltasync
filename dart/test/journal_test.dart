import 'dart:convert';
import 'package:deltasync/deltasync.dart';
import 'package:test/test.dart';

class MemoryStore implements SnapshotStore {
  final data = <String, String>{};
  bool fail = false;
  @override
  Future<String?> read(String key) async => data[key];
  @override
  Future<void> write(String key, String value) async {
    if (fail) throw StateError('full');
    data[key] = value;
  }

  @override
  Future<void> remove(String key) async {
    data.remove(key);
  }
}

final uri = Uri.parse('wss://example.org/items?ticket=old');
final fresh = uri.replace(query: 'ticket=new');
DeltaView initial([String name = 'abc']) => DeltaView.decode(jsonEncode({
      'v': 1,
      'cursor': {
        'epoch': [1, 2, 3, 4],
        'rev': 0
      },
      'rows': [
        {'id': 'item', 'name': name}
      ]
    }));
DeltaView edit(DeltaView view, int n) => DeltaView.decode(
    jsonEncode({
      'v': 1,
      'cursor': {...view.cursor, 'rev': view.revision + 1},
      'base': view.revision,
      'changes': [
        {
          'set': {
            'item': {'value': n}
          }
        }
      ]
    }),
    previous: view);

void main() {
  late MemoryStore store;
  ViewCache open() => ViewCache(store, scope: 'one');
  setUp(() {
    store = MemoryStore();
  });

  test(
      'ordinary key/value store persists just the coalesced frames then resumes',
      () async {
    final cache = open();
    final first = initial('😀' * 1000);
    await cache.save(uri, first);
    final base = store.data.values.single;
    final second = edit(first, 1);
    final a = cache.save(uri, second);
    final third = edit(second, 2);
    final b = cache.save(fresh, third);
    await Future.wait([a, b]);
    expect(store.data, hasLength(2));
    expect(store.data.values.first, base);
    expect(store.data.values.last.length, lessThan(500));
    final restored = await open().load(fresh);
    expect(restored!.encode(), third.encode());
    expect(restored.live, isFalse);
    expect(first.rows.single.containsKey('value'), isFalse);
    await cache.save(uri, edit(third, 3));
    store.data.remove(store.data.keys.elementAt(1));
    expect((await open().load(uri))!.revision, 0);
    await open().clear(fresh);
    expect(store.data, isEmpty);
  });

  test(
      'failed write does not advance disk cursor, equal cursors cannot mix branches',
      () async {
    final cache = open();
    final a = initial('a');
    await cache.save(uri, a);
    final b = edit(a, 1);
    store.fail = true;
    await expectLater(cache.save(uri, b), throwsStateError);
    expect((await open().load(uri))!.revision, 0);
    store.fail = false;
    await cache.save(uri, b);
    final other = edit(edit(initial('other'), 7), 9);
    await cache.save(uri, other);
    expect((await open().load(uri))!.encode(), other.encode());
  });

  test('rotates bounded slots, compacts a history gap and enforces byte limits',
      () async {
    final cache = open();
    var view = initial();
    await cache.save(uri, view);
    for (var i = 0; i < 129; i++) {
      view = edit(view, i);
      await cache.save(uri, view);
    }
    expect(store.data, hasLength(1));
    expect((await open().load(uri))!.encode(), view.encode());
    for (var i = 0; i < 260; i++) {
      view = edit(view, i);
    }
    await cache.save(uri, view);
    expect(store.data, hasLength(1));
    expect((await open().load(uri))!.encode(), view.encode());
    final tiny = ViewCache(store, scope: 'one', maxBytes: 220);
    await tiny.save(uri, view);
    final next = edit(view, 0);
    await tiny.save(uri, next);
    expect(store.data, hasLength(1));
    expect((await tiny.load(uri))!.encode(), next.encode());
    await tiny.save(uri, initial('😀' * 50));
    expect(store.data, isEmpty);
  });

  test('a cached revision expires even with intact journal records', () async {
    final cache = open();
    final view = initial();
    await cache.save(uri, view);
    await cache.save(uri, edit(view, 42));
    await Future<void>.delayed(const Duration(milliseconds: 10));
    expect(
        await ViewCache(store,
                scope: 'one', maxAge: const Duration(milliseconds: 1))
            .load(uri),
        isNull);
    expect((await open().load(uri))!.revision, 1);
  });
}
