// Compile to native code before measuring. No server or disk store required.
import 'dart:convert';
import 'dart:io';

import 'package:deltasync/deltasync.dart';
import 'package:deltasync/src/sequence.dart';

const size = 100000;
const epoch = [1, 2, 3, 4];
Map<String, dynamic> cursor(int rev) => {'epoch': epoch, 'rev': rev};

String replay(int rev, List<Map<String, dynamic>> changes) => jsonEncode({
      'v': 1,
      'base': rev,
      'cursor': cursor(rev + changes.length),
      'changes': changes,
    });

Map<String, dynamic> edit(
        List<String> from, List<String> to, List<List<Object>> ops) =>
    {
      'base_len': from.length,
      'len': to.length,
      'base_hash': sequenceFingerprint(from),
      'hash': sequenceFingerprint(to),
      'ops': ops,
    };

Map<String, dynamic> status(int i, int value) => {
      'set': {
        '${i + 1}': {'status': value}
      },
    };

Map<String, num> measure(
    int count, void Function(int) run, void Function(int) check) {
  final times = <double>[];
  final clock = Stopwatch();
  for (var i = 0; i < count; i++) {
    clock.reset();
    clock.start();
    run(i);
    clock.stop();
    check(i);
    times.add(clock.elapsedTicks * 1000000 / clock.frequency);
  }
  times.sort();
  double at(int p) => times[((count * p + 99) ~/ 100) - 1];
  return {'samples': count, 'p50': at(50), 'p95': at(95)};
}

void verify(bool ok) {
  if (!ok) throw StateError('Incorrect benchmark result');
}

void main() {
  final ids = List.generate(size, (i) => '${i + 1}');
  final snapshot = jsonEncode({
    'v': 1,
    'cursor': cursor(0),
    'rows': [
      for (var i = 0; i < size; i++)
        {'id': ids[i], 'priority': i + 1, 'status': 0}
    ]
  });
  final results = <String, Object>{};
  late DeltaView view;
  results['snapshot'] =
      measure(5, (_) => view = DeltaView.decode(snapshot), (_) {
    verify(view.rows.length == size && view.rows.last['id'] == ids.last);
  });
  final original = view;
  // Different keys prevent repeatedly hitting just one row or one bucket.
  int position(int i) => (i * 7919) % size;
  final frames =
      List.generate(36, (i) => replay(i, [status(position(i), i + 1)]));
  for (var i = 0; i < 5; i++) {
    view = DeltaView.decode(frames[i], previous: view);
  }
  results['status'] = measure(31, (i) {
    view = DeltaView.decode(frames[i + 5], previous: view);
  }, (i) {
    final pos = position(i + 5);
    verify(
        view.rows[pos]['status'] == i + 6 && original.rows[pos]['status'] == 0);
  });
  final batches = List.generate(
      9,
      (i) => replay(36 + i * 32,
          [for (var j = 0; j < 32; j++) status(position(j), 1000 + i)]));
  results['replay32'] = measure(9, (i) {
    view = DeltaView.decode(batches[i], previous: view);
  }, (i) {
    verify(view.revision == 36 + (i + 1) * 32);
    for (var j = 0; j < 32; j++) {
      verify(view.rows[position(j)]['status'] == 1000 + i);
    }
  });
  final moved = [ids.last, ...ids.take(size - 1)];
  final forward = edit(ids, moved, [
    [0, size - 1, 1],
    [0, 0, size - 1]
  ]);
  final backward = edit(moved, ids, [
    [0, 1, size - 1],
    [0, 0, 1]
  ]);
  final moves = List.generate(
      10,
      (i) => replay(view.revision + i, [
            {'edit': i.isEven ? forward : backward}
          ]));
  results['move'] = measure(10, (i) {
    view = DeltaView.decode(moves[i], previous: view);
  }, (i) {
    verify(view.rows.first['id'] == (i.isEven ? ids.last : ids.first));
  });
  final replacement = [...ids.take(size - 1), 'new'];
  Map<String, dynamic> replace(List<String> before, List<String> after) => {
        'remove': [before.last],
        'add': {
          after.last: {'id': after.last, 'priority': size, 'status': 0}
        },
        'edit': edit(before, after, [
          [0, 0, size - 1],
          [
            1,
            [after.last]
          ]
        ]),
      };
  final add = replace(ids, replacement), undo = replace(replacement, ids);
  final changes = List.generate(
      10, (i) => replay(view.revision + i, [i.isEven ? add : undo]));
  results['replace'] = measure(10, (i) {
    view = DeltaView.decode(changes[i], previous: view);
  }, (i) {
    verify(view.rows.last['id'] == (i.isEven ? 'new' : ids.last));
  });
  late String encoded;
  results['encode'] = measure(5, (_) => encoded = view.encode(),
      (_) => verify(encoded.length >= snapshot.length));
  verify(original.encode().length == snapshot.length);
  verify(DeltaView.decode(encoded).revision == view.revision);
  print(jsonEncode({
    'sdk': Platform.version.split(' ').first,
    'rows': size,
    'snapshot_bytes': snapshot.length,
    'unit': 'us',
    'metrics': results
  }));
}
