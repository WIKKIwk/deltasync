// Client calls shared with the 0.1 source at f08337b. Use public imports only.
import 'dart:convert';
import 'package:deltasync/deltasync.dart';
import 'package:deltasync/patch.dart';
import 'package:stream_channel/stream_channel.dart';
import 'package:test/test.dart';

class _Store implements SnapshotStore {
  final values = <String, String>{};
  @override
  Future<String?> read(String key) async => values[key];
  @override
  Future<void> write(String key, String value) async {
    values[key] = value;
  }

  @override
  Future<void> remove(String key) async {
    values.remove(key);
  }
}

void main() {
  test('v1 cache, injected transport, resume, and logout', () async {
    final uri = Uri.parse('wss://example.test/items');
    final store = _Store();
    final cache = ViewCache(store, scope: 'legacy');
    final baseline = DeltaView.decode(
        '{"v":1,"cursor":{"epoch":[1,2,3,4],"rev":0},"rows":[{"id":"a","s":1}]}');
    await cache.save(uri, baseline);
    final client = DeltaSync(uri,
        cache: cache,
        onError: (e) => fail('$e'),
        retryDelay: (_) => Duration.zero,
        connect: (endpoint) {
          expect(endpoint, uri);
          final channel = StreamChannelController<dynamic>();
          channel.local.stream.listen((message) {
            final hello = jsonDecode(message as String);
            expect(hello['v'], 1);
            expect(hello['cursor'], baseline.cursor);
            channel.local.sink.add(
                '{"v":1,"base":0,"cursor":{"epoch":[1,2,3,4],"rev":1},"changes":[{"set":{"a":{"s":2}}}]}');
          });
          return channel.foreign;
        });
    final views = await client.watch().take(2).toList();
    expect(views.map((v) => v.live), [false, true]);
    final List<RowData> rows = views.last.rows;
    expect(rows.single['s'], 2);
    expect(views.first.rows.single['s'], 1);
    expect(DeltaView.decode(views.last.encode()).revision, 1);
    expect(client.current!.revision, 1);
    await client.close(clearCache: true);
    expect(store.values, isEmpty);
  }, timeout: const Timeout(Duration(seconds: 5)));

  test('standalone patch import', () {
    int decode(Object? v) => v as int;
    expect(
        applyMapPatch({
          'a': 1
        }, {
          'remove': ['a'],
          'upsert': {'b': 2}
        }, decode),
        {'b': 2});
    final values = {
      'scope': {'a': 1}
    };
    expect(applyNestedPatch(values, null, decode), same(values));
    expect(sequenceFingerprint(['a']), isNotEmpty);
  });
}
