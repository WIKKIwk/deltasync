import 'package:deltasync/src/sequence.dart';
import 'package:test/test.dart';

void main() {
  test('Rust fingerprint includes UTF-8 and exact ID boundaries', () {
    expect(
        sequenceFingerprint(['order-000000', 'ўзбек-😀']), '054688fb8e618984');
  });
  test('ranges copy from original; wrong base or duplicate fails', () {
    final ids = ['a', 'b', 'c'];
    final edit = {
      'base_len': 3,
      'base_hash': sequenceFingerprint(ids),
      'len': 3,
      'hash': sequenceFingerprint(['c', 'a', 'x']),
      'ops': [
        [0, 2, 1],
        [0, 0, 1],
        [
          1,
          ['x']
        ]
      ],
    };
    expect(applySequenceEdit(ids, edit), ['c', 'a', 'x']);
    expect(
        () => applySequenceEdit(['b', 'a', 'c'], edit), throwsFormatException);
    expect(
        () => applySequenceEdit(ids, {
              ...edit,
              'ops': [
                [0, 0, 2],
                [0, 0, 1]
              ]
            }),
        throwsFormatException);
  });
}
