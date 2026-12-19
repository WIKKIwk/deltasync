import 'dart:convert';
import 'dart:io';
import 'package:deltasync/src/view.dart';
import 'package:test/test.dart';

void main() {
  test(
      'Rust changes rebuild the exact ordered snapshot and share untouched rows',
      () {
    final lines = File('test/frames.jsonl').readAsLinesSync();
    final before = DeltaView.decode(lines[0]);
    final after = DeltaView.decode(lines[1], previous: before);
    expect(lines[1], contains('"edit"'));
    expect(after.rows, DeltaView.decode(lines[2]).rows);
    expect(after.rows[0].containsKey('old'), isFalse);
    expect(after.rows[0].containsKey('comment'), isTrue);
    expect(identical(before.rows[1], after.rows[2]), isTrue);
    expect(() => after.rows[0]['status'] = 'bad', throwsUnsupportedError);
    expect(() => DeltaView.decode(lines[1], previous: after),
        throwsFormatException);
    final malformed = jsonDecode(lines[1]);
    malformed['changes'][1]['edit']['hash'] = 'ffffffffffffffff';
    expect(() => DeltaView.decode(jsonEncode(malformed), previous: before),
        throwsFormatException);
    expect(before.rows.first['status'], 'queued');
  });
}
