// Validate every frame from benchmarks/ordered-json outside the timed loop.
import 'dart:convert';
import 'dart:io';

import 'package:deltasync/deltasync.dart';

void main(List<String> args) {
  final report = jsonDecode(File(args.single).readAsStringSync());
  final cases = report['cases'] as Map<String, dynamic>;
  const count = 100000;
  if (report['rows'] != count || report['runs'] != 9 || cases.length != 3) {
    throw FormatException('Unexpected benchmark dimensions');
  }
  final baseline = List.generate(
    count,
    (i) => {'id': '${i + 1}', 'priority': i + 1, 'status': 0},
  );
  var checked = 0;
  for (final name in ['status', 'batch', 'move']) {
    final samples = cases[name]['samples'] as List;
    if (samples.length != report['runs']) {
      throw FormatException('Incomplete samples for $name');
    }
    for (final sample in samples) {
      final result = sample['deltasync'];
      final wire = result['frame'] as String;
      final epoch = jsonDecode(wire)['cursor']['epoch'];
      final base = DeltaView.decode(jsonEncode({
        'v': 1,
        'cursor': {'epoch': epoch, 'rev': 0},
        'rows': baseline,
      }));
      final view = DeltaView.decode(wire, previous: base);
      if (view.revision != 1 ||
          view.rows.length != count ||
          utf8.encode(wire).length != result['bytes']) {
        throw StateError('Bad frame for $name');
      }
      var i = 0;
      for (final row in view.rows) {
        final first = name == 'move' && i == 0;
        final id = name == 'move' ? (first ? count : i) : i + 1;
        final changed = (name == 'status' && i == count ~/ 2) ||
            (name == 'batch' && i < 96);
        if (row.length != 3 ||
            row['id'] != '$id' ||
            row['priority'] != (first ? -1 : id) ||
            row['status'] != (changed ? 1 : 0)) {
          throw StateError('Wrong $name row at index $i');
        }
        i++;
      }
      checked++;
    }
  }
  print('Verified $checked frames of $count ordered rows each.');
}
