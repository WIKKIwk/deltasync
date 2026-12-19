import 'dart:convert';
import 'package:deltasync/src/view.dart';
import 'package:test/test.dart';

const cursor = {
  'epoch': [4, 2, 7, 1],
  'rev': 6
};
DeltaView snapshot(List<RowData> rows) =>
    DeltaView.decode(jsonEncode({'v': 1, 'cursor': cursor, 'rows': rows}));

void main() {
  test('small and expanded buckets distinguish IDs and preserve old snapshots',
      () {
    // Choose keys sharing the first radix branch on both the VM and web.
    final groups = <int, List<String>>{};
    for (var i = 0; i < 2048; i++) {
      final id = 'item-$i';
      (groups[id.hashCode & 31] ??= []).add(id);
    }
    final colliding = groups.values.firstWhere((g) => g.length >= 10);
    final others =
        groups.values.where((g) => g != colliding).expand((g) => g).take(65);
    for (final count in [1, 8, 9, 10]) {
      final ids = [...colliding.take(count), ...others];
      final rows = [
        for (final id in ids) {'id': id}
      ];
      expect(() => snapshot([...rows, rows.first]), throwsFormatException);
      final base = decodeCheckpoint(encodeCheckpoint(snapshot(rows)));
      final order = [...ids.skip(1), 'added'];
      final next = DeltaView.decode(
          jsonEncode({
            'v': 1,
            'base': 6,
            'cursor': {...cursor, 'rev': 7},
            'changes': [
              {
                'remove': [ids.first],
                'set': {
                  for (final id in ids.skip(1)) id: {'seen': id}
                },
                'add': {
                  'added': {'id': 'added'}
                },
                'order': order,
              }
            ]
          }),
          previous: base);
      expect(next.rows.map((r) => r['id']), orderedEquals(order));
      expect(next.rows.take(ids.length - 1).map((r) => r['seen']),
          orderedEquals(ids.skip(1)));
      expect(base.rows, rows);
      expect(next.rows.last.containsKey('seen'), isFalse);
    }
  });

  test('bulk indexes support lookup, growth and slot reuse across radix levels',
      () {
    for (final size in [32, 64, 65, 2048, 2049, 65537]) {
      final ids = List.generate(size, (i) => 'sku-$i');
      final original = snapshot([
        for (final id in ids) {'id': id}
      ]);
      final restored = decodeCheckpoint(encodeCheckpoint(original));
      final middle = size ~/ 2;
      final order = [...ids, 'new']..[middle] = 'replacement';
      final next = DeltaView.decode(
          jsonEncode({
            'v': 1,
            'base': 6,
            'cursor': {...cursor, 'rev': 7},
            'changes': [
              {
                'remove': [ids[middle]],
                'add': {
                  'replacement': {'id': 'replacement'},
                  'new': {'id': 'new'}
                },
                'set': {
                  ids.last: {'status': 'done'}
                },
                'order': order,
              }
            ]
          }),
          previous: restored);
      expect(next.rows.map((r) => r['id']), orderedEquals(order));
      expect(next.rows[size - 1]['status'], 'done');
      expect(restored.rows[middle]['id'], ids[middle]);
      expect(restored.rows.last.containsKey('status'), isFalse);
      expect(next.rows.first, same(restored.rows.first));
    }
    expect(
        () => snapshot([
              for (var i = 0; i < 2050; i++) {'id': 'sku-$i'},
              {'id': 'sku-0'}
            ]),
        throwsFormatException);
  });

  test(
      'blocks keep field order, missing and null values and deeply immutable JSON',
      () {
    final original = snapshot([
      for (var i = 0; i < 258; i++)
        {
          'value': [
            null,
            {'flag': true}
          ],
          'id': 'ўзбек😀$i',
          '': null,
          'score': i + 0.5,
        },
      {'id': 'a', 'value': null},
      {'value': false, 'id': 'b'},
      {'id': 'c'},
      {'id': 'd'},
    ]);
    final data = encodeCheckpoint(original);
    expect(data.length, lessThan(original.encode().length));
    expect(() => DeltaView.decode(data), throwsFormatException);
    final view = decodeCheckpoint(data);
    expect(view.encode(), original.encode());
    expect(encodeCheckpoint(view), data);
    final row = view.rows[128];
    expect(row.containsKey(''), isTrue);
    expect(row.containsKey('missing'), isFalse);
    expect(row['missing'], isNull);
    expect(() => row['id'] = 'bad', throwsUnsupportedError);
    expect(() => row.remove('score'), throwsUnsupportedError);
    expect(() => row['value'][1]['flag'] = false, throwsUnsupportedError);
    expect(() => row['value'].clear(), throwsUnsupportedError);
    expect(() => view.cursor['epoch'][0] = 5, throwsUnsupportedError);
    final next = DeltaView.decode(
        jsonEncode({
          'v': 1,
          'base': 6,
          'cursor': {...cursor, 'rev': 7},
          'changes': [
            {
              'unset': {
                'ўзбек😀128': ['']
              },
              'set': {
                'ўзбек😀128': {'score': 3}
              },
            }
          ]
        }),
        previous: view);
    expect(next.rows[128].containsKey(''), isFalse);
    expect(next.rows[128]['score'], 3);
    expect(next.rows[129], same(view.rows[129]));
    expect(view.encode(), original.encode());
  });

  test('empty and singleton checkpoints and legacy snapshots round trip', () {
    for (final view in [
      snapshot([]),
      snapshot([
        {'id': 'abc'}
      ]),
      snapshot([
        {'id': 'one'},
        {'id': 'two'}
      ])
    ]) {
      expect(decodeCheckpoint(view.encode()).encode(), view.encode());
      expect(decodeCheckpoint(encodeCheckpoint(view)).encode(), view.encode());
    }
  });

  test('bad versions, field layouts, lengths, IDs or cursors never publish',
      () {
    final valid = [
      ['id'],
      ['a', 'b']
    ];
    for (final data in [
      [2, cursor, valid],
      [
        1,
        {...cursor, 'rev': -1},
        valid
      ],
      [
        1,
        cursor,
        [
          ['id', 'id'],
          ['a', 'b']
        ]
      ],
      [
        1,
        cursor,
        [
          ['id', 'key'],
          ['a']
        ]
      ],
      [
        1,
        cursor,
        [
          ['x'],
          ['a']
        ]
      ],
      [
        1,
        cursor,
        [
          ['id'],
          [null]
        ]
      ],
      [
        1,
        cursor,
        [
          ['id'],
          ['']
        ]
      ],
      [
        1,
        cursor,
        [
          ['id'],
          ['a', 'a']
        ]
      ],
      [
        1,
        cursor,
        valid,
        {'id': 'a'}
      ],
      [1, cursor, valid, null],
      [
        1,
        cursor,
        [
          ['id'],
          List.generate(129, (i) => '$i')
        ]
      ],
    ]) {
      expect(() => decodeCheckpoint(jsonEncode(data)), throwsFormatException);
    }
  });
}
