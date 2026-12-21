import 'dart:convert';
import 'package:deltasync/src/view.dart';
import 'package:test/test.dart';

void main() {
  const epoch = [11, 22, 33, 44];
  DeltaView initial() => DeltaView.decode(jsonEncode({
        'v': 1,
        'cursor': {'epoch': epoch, 'rev': 0},
        'rows': [
          for (final id in ['01', '1', 'ü', 'last']) {'id': id, 'state': 0}
        ]
      }));
  String frame(Map<String, dynamic> group, {bool mixed = false}) => jsonEncode({
        'v': 1,
        'base': 0,
        'cursor': {'epoch': epoch, 'rev': 1},
        'changes': [
          {
            'set_many': group,
            if (mixed) 'remove': ['last']
          }
        ]
      });
  test('shared field updates preserve order, immutable values and disk replay',
      () {
    final before = initial();
    expect(jsonDecode(before.hello)['set_many'], true);
    final token = trackForCache(before);
    final message = frame({
      'ids': ['1', 'ü'],
      'fields': {
        'state': 1,
        'note': null,
        'tags': ['ok']
      }
    });
    final next = DeltaView.decode(message, previous: before);
    expect(next.rows.map((r) => r['state']), [0, 1, 1, 0]);
    expect(next.rows[2].containsKey('note'), true);
    expect(identical(before.rows.first, next.rows.first), true);
    expect(() => next.rows[1]['tags'].add(2), throwsUnsupportedError);
    expect(before.rows[1]['state'], 0);
    final restored = replayJournal(before, journalSince(next, token)!);
    expect(restored.encode(), next.encode());
  });
  test('invalid targets, identity edits and mixed operations fail atomically',
      () {
    final before = initial();
    final valid = {
      'ids': ['1', 'ü'],
      'fields': {'state': 1}
    };
    for (final message in [
      frame(valid, mixed: true),
      for (final ids in [
        [],
        ['1'],
        ['1', '1'],
        ['ü', 'unknown'],
        ['1', null]
      ])
        frame({...valid, 'ids': ids}),
      frame({
        ...valid,
        'fields': {'id': 'new'}
      }),
      frame({...valid, 'fields': {}}),
      frame({...valid, 'extra': 1}),
    ]) {
      expect(() => DeltaView.decode(message, previous: before),
          throwsFormatException);
      expect(before.rows.map((r) => r['state']), [0, 0, 0, 0]);
    }
  });
}
