import 'dart:convert';
import 'package:deltasync/src/view.dart';
import 'package:test/test.dart';

const epoch = [4, 1, 0, 2];
Map<String, dynamic> cursor(int n) => {'epoch': epoch, 'rev': n};
const id = 'ўзбек😀';
String frame(int base, List<RowData> changes) => jsonEncode({
      'v': 1,
      'cursor': cursor(base + changes.length),
      'base': base,
      'changes': changes,
    });
RowData set(String key, dynamic value) => {
      'set': {
        key: {'state': value}
      }
    };

void main() {
  late DeltaView first;
  late Object token;
  setUp(() {
    first = DeltaView.decode(jsonEncode({
      'v': 1,
      'cursor': cursor(10),
      'rows': [
        {'id': id, 'state': 'old'},
        {'id': 'b'},
        {'id': 'c'}
      ],
    }));
    token = trackForCache(first);
  });

  test(
      'scalar batches restore the exact live cursor and ordered immutable rows',
      () {
    final one = frame(10, [set(id, true), set('b', 3.25)]);
    final two = frame(12, [set(id, null), set('b', 'line\n2')]);
    final live =
        DeltaView.decode(two, previous: DeltaView.decode(one, previous: first));
    final payload = journalSince(live, token)!;
    expect(payload.length, lessThan(jsonEncode([one, two]).length));
    expect(jsonDecode(payload).first, 10);
    final loaded = replayJournal(first, payload);
    expect(loaded.encode(), live.encode());
    expect(loaded.revision, 14);
    expect(loaded.rows.last, same(first.rows.last));
    expect(() => loaded.rows.first['state'] = 0, throwsUnsupportedError);
    expect(first.rows.first['state'], 'old');
    expect(
        replayJournal(first, jsonEncode([one, two])).encode(), live.encode());
    expect(journalSince(loaded, Object()), isNull);
  });

  test(
      'mixed shapes, nested values and multiple rows per change retain the wire path',
      () {
    for (final changes in <List<RowData>>[
      [
        set(id, {'a': 1})
      ],
      [
        set('b', [1, 2])
      ],
      [
        set(id, 2),
        {
          'set': {
            'c': {'other': true}
          }
        }
      ],
      [
        {
          'set': {
            id: {'state': 1},
            'b': {'state': 0}
          }
        }
      ],
      [
        {
          'set': {
            'b': {'state': 1, 'other': null}
          }
        }
      ],
      [
        {
          'unset': {
            id: ['state']
          }
        }
      ],
    ]) {
      final msg = frame(10, changes);
      final view = DeltaView.decode(msg, previous: first);
      final payload = journalSince(view, token)!;
      expect(jsonDecode(payload), [msg]);
      expect(replayJournal(first, payload).encode(), view.encode());
    }
    expect(journalSince(first, token), '[]');
    expect(replayJournal(first, '[]'), same(first));
  });

  test(
      'invalid compact batches never publish partial edits or advance the cursor',
      () {
    final before = first.encode();
    for (final invalid in [
      [9, cursor(11), 'state', id, 0],
      [10, cursor(12), 'state', id, 0],
      [
        10,
        {
          'epoch': [0, 0, 0, 0],
          'rev': 11
        },
        'state',
        id,
        0
      ],
      [10, cursor(11), 'id', id, 'other'],
      [10, cursor(11), 'state', id],
      [10, cursor(11), 'state', id, {}],
      [10, cursor(11), 'state', 42, 0],
      [10, cursor(12), 'state', id, 'changed', 'unknown', 1],
    ]) {
      expect(() => replayJournal(first, jsonEncode(invalid)),
          throwsFormatException);
      expect(first.encode(), before);
    }
  });
}
