import 'dart:convert';
import 'dart:math';
import 'package:deltasync/deltasync.dart';
import 'package:deltasync/src/sequence.dart';
import 'package:test/test.dart';

const epoch = [1, 2, 3, 4];
DeltaView snapshot(List<RowData> rows) => DeltaView.decode(jsonEncode({
      'v': 1,
      'cursor': {'epoch': epoch, 'rev': 0},
      'rows': rows,
    }));
DeltaView apply(DeltaView view, List<RowData> changes) => DeltaView.decode(
    jsonEncode({
      'v': 1,
      'cursor': {'epoch': epoch, 'rev': view.revision + changes.length},
      'base': view.revision,
      'changes': changes,
    }),
    previous: view);

RowData edit(List<String> base, List<String> after, List<List<Object>> ops) => {
      'base_len': base.length,
      'base_hash': sequenceFingerprint(base),
      'len': after.length,
      'hash': sequenceFingerprint(after),
      'ops': ops,
    };

void main() {
  test(
      'replayed moves validate the exact order across repeated and new prefixes',
      () {
    final ids = List.generate(1025, (i) => 'row-$i');
    final first = snapshot([
      for (final id in ids) {'id': id}
    ]);
    var current = first;
    for (final n in [1, 1, 2, 3, 1]) {
      final moved = [...ids.skip(ids.length - n), ...ids.take(ids.length - n)];
      final forward = edit(ids, moved, [
        [0, ids.length - n, n],
        [0, 0, ids.length - n]
      ]);
      final reverse = edit(moved, ids, [
        [0, n, ids.length - n],
        [0, 0, n]
      ]);
      current = apply(current, [
        {'edit': forward}
      ]);
      expect(current.rows.map((r) => r['id']), moved);
      expect(
          () => apply(current, [
                {
                  'edit': {...reverse, 'hash': forward['hash']}
                }
              ]),
          throwsFormatException);
      current = apply(current, [
        {'edit': reverse}
      ]);
      expect(current.rows.map((r) => r['id']), ids);
    }
    expect(first.rows.map((r) => r['id']), ids);
  });

  test('copy ranges and literals preserve exact IDs across page boundaries',
      () {
    final random = Random(92);
    var ids = List.generate(2051, (i) => 'ўзбек-$i');
    final initial = snapshot([
      for (final id in ids) {'id': id}
    ]);
    var view = initial;
    final held = <(DeltaView, List<String>)>[];
    for (var i = 0; i < 400; i++) {
      final a = random.nextInt(ids.length);
      final b = a + 1 + random.nextInt(ids.length - a);
      final c = b + random.nextInt(ids.length - b + 1);
      final replace = i % 3 == 0;
      final next = [
        ...ids.take(a),
        ...ids.getRange(b, c),
        if (replace) '🧵-$i' else ids[a],
        ...ids.getRange(a + 1, b),
        ...ids.skip(c),
      ];
      final ops = <List<Object>>[
        if (a > 0) [0, 0, a],
        if (b < c) [0, b, c - b],
        if (replace)
          [
            1,
            ['🧵-$i']
          ]
        else
          [0, a, 1],
        if (a + 1 < b) [0, a + 1, b - a - 1],
        if (c < ids.length) [0, c, ids.length - c],
      ];
      final change = {
        if (replace)
          'add': {
            '🧵-$i': {'id': '🧵-$i'}
          },
        if (replace) 'remove': [ids[a]],
        'edit': edit(ids, next, ops),
      };
      view = apply(view, [
        change,
        {
          'set': {
            next[a]: {'v': i}
          }
        }
      ]);
      expect(view.rows[a]['v'], i);
      expect(view.rows.map((r) => r['id']), next);
      ids = next;
      if (i % 50 == 0) held.add((view, ids));
    }
    for (final (old, expected) in held) {
      expect(old.rows.map((r) => r['id']), expected);
      final rotated = [expected.last, ...expected.take(expected.length - 1)];
      final fork = apply(old, [
        {
          'edit': edit(expected, rotated, [
            [0, expected.length - 1, 1],
            [0, 0, expected.length - 1]
          ])
        }
      ]);
      expect(fork.rows.map((r) => r['id']), rotated);
    }
  });

  test(
      'reject overlapping ranges, omitted survivors and corrupt hashes atomically',
      () {
    const ids = ['A', 'B', 'C'];
    final base = snapshot([
      for (final id in ids) {'id': id}
    ]);
    final valid = edit(ids, [
      'B',
      'C',
      'A'
    ], [
      [0, 1, 2],
      [
        1,
        ['A']
      ]
    ]);
    final removed = edit(ids, [
      'B',
      'C'
    ], [
      [0, 1, 2]
    ]);
    final before = base.encode();
    for (final bad in <RowData>[
      {
        'edit': edit(ids, [
          'A',
          'B',
          'B'
        ], [
          [0, 0, 2],
          [0, 1, 1]
        ])
      },
      {
        'edit': edit(ids, [
          'B',
          'C',
          'B'
        ], [
          [0, 1, 2],
          [
            1,
            ['B']
          ]
        ])
      },
      {
        'edit': removed,
        'remove': ['C']
      },
      {
        'edit': {...valid, 'hash': '0000000000000000'}
      },
      {
        'edit': {...valid, 'base_hash': '0000000000000000'}
      },
      {'edit': valid, 'order': ids},
    ]) {
      expect(() => apply(base, [bad]), throwsFormatException);
      expect(base.encode(), before);
      expect(
          apply(base, [
            {'edit': valid}
          ]).rows.last,
          same(base.rows.first));
    }
    final empty = apply(base, [
      {'remove': ids, 'edit': edit(ids, [], [])}
    ]);
    final back = apply(empty, [
      {
        'add': {
          for (final id in ids) id: {'id': id}
        },
        'edit': edit(
            [],
            ids,
            [
              [1, ids]
            ])
      }
    ]);
    expect(back.rows, base.rows);
  });

  test('slot growth, removal, reuse and reset preserve held snapshots', () {
    final initial = snapshot(List.generate(
        32,
        (i) => {
              'id': 'k$i',
              'obj': {
                'list': [i]
              },
            }));
    final keys = [for (var i = 0; i < 32; i++) 'k$i'];
    final grown = apply(initial, [
      {
        'add': {
          'x': {'id': 'x'}
        },
        'order': [...keys, 'x']
      },
      {
        'remove': ['k0'],
        'order': [...keys.skip(1), 'x']
      },
    ]);
    final reused = apply(grown, [
      {
        'add': {
          'y': {'id': 'y'}
        },
        'order': ['y', ...keys.skip(1), 'x']
      }
    ]);
    final reset = apply(reused, [
      {
        'remove': [for (final row in reused.rows) row['id']],
        'order': []
      },
      {
        'add': {
          'only': {'id': 'only'}
        },
        'order': ['only']
      },
    ]);
    expect(reset.rows.single['id'], 'only');
    expect(reused.rows.first['id'], 'y');
    expect(grown.rows.first['id'], 'k1');
    expect(initial.rows.first['id'], 'k0');
    expect(initial.rows[1], same(reused.rows[1]));
    expect(() => initial.rows.first['obj']['list'][0] = 99,
        throwsUnsupportedError);
    expect(() => initial.cursor['epoch'][0] = 0, throwsUnsupportedError);
    expect(() => reused.rows[-1], throwsRangeError);
    expect(() => reused.rows[reused.rows.length], throwsRangeError);
  });

  test('field replay shares untouched rows and keeps branches immutable', () {
    final initial = snapshot(List.generate(4000, (i) => {'id': 'k$i', 'a': 0}));
    final updates = List.generate(
        256,
        (i) => <String, dynamic>{
              'set': {
                'k${i * 13}': {'a': i + 1}
              },
            });
    final next = apply(initial.disconnected(), updates);
    final other = apply(initial, [
      {
        'set': {
          'k0': {
            'x': [1, 2]
          }
        }
      }
    ]);
    expect(initial.rows.first['a'], 0);
    expect(next.rows.first['a'], 1);
    expect(other.rows.first['a'], 0);
    expect(next.rows.last, same(initial.rows.last));
    expect(apply(next.disconnected(), []).rows, same(next.rows));
    expect(() => next.rows.clear(), throwsUnsupportedError);
    expect(() => next.rows[0] = initial.rows.first, throwsUnsupportedError);
    expect(() => other.rows.first['x'].add(3), throwsUnsupportedError);
    expect(DeltaView.decode(next.encode()).rows, next.rows);
    expect(next.revision, 256);
    for (var i = 0; i < 256; i++) {
      expect(next.rows[i * 13]['a'], i + 1);
      expect(initial.rows[i * 13]['a'], 0);
    }
  });

  test('failed batch cannot leak edits into earlier snapshots', () {
    final view = snapshot([
      {'id': '001', 'flag': true},
      {'id': '1'}
    ]);
    final original = view.encode();
    for (final bad in <RowData>[
      {
        'set': {
          'missing': {'a': 1}
        }
      },
      {
        'unset': {
          '1': ['id']
        }
      },
      {
        'remove': ['001', '001']
      },
      {
        'remove': ['001'],
        'add': {
          'new': {'id': 'new'}
        }
      },
      {
        'order': ['1', '1']
      },
      {
        'add': {
          '1': {'id': '1'}
        }
      },
    ]) {
      expect(
          () => apply(view, [
                {
                  'set': {
                    '1': {'a': 2}
                  }
                },
                bad
              ]),
          throwsFormatException);
      expect(view.encode(), original);
    }
    final replaced = apply(view, [
      {
        'remove': ['001'],
        'add': {
          '001': {'id': '001'}
        }
      }
    ]);
    expect(replaced.rows.first, {'id': '001'});
    expect(replaced.rows.last, same(view.rows.last));
  });

  test('random mixed changes agree with full materialization and held views',
      () {
    final random = Random(74);
    final rows =
        List.generate(150, (i) => <String, dynamic>{'id': 'row-$i', 'v': 0});
    var view = snapshot(rows);
    final saved = <(DeltaView, String)>[];
    for (var i = 1; i <= 350; i++) {
      final pos = random.nextInt(rows.length);
      final id = rows[pos]['id'] as String;
      final change = <String, dynamic>{};
      switch (random.nextInt(4)) {
        case 0:
          final row = {'id': 'new-$i', 'v': i};
          change['remove'] = [id];
          change['add'] = {row['id']: row};
          rows[pos] = row;
        case 1:
          rows.insert(random.nextInt(rows.length), rows.removeAt(pos));
        default:
          rows[pos]['v'] = i;
          change['set'] = {
            id: {'v': i}
          };
      }
      if (!change.containsKey('set')) {
        change['order'] = [for (final row in rows) row['id']];
      }
      view = apply(view, [change]);
      if (i % 20 == 0) saved.add((view, view.encode()));
      expect(view.rows, rows);
    }
    for (final (old, encoded) in saved) {
      expect(old.encode(), encoded);
    }
  });
}
