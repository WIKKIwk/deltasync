import 'package:deltasync/patch.dart';
import 'package:test/test.dart';

void main() {
  test('scoped changes share untouched data and preserve the baseline', () {
    final old = {
      'x': {'a': 1, 'b': 2},
      'y': <String, int>{},
      'same': {'c': 4}
    };
    final next = applyNestedPatch(
        old,
        {
          'scopes': {
            'x': {
              'upsert': {'a': 3},
              'remove': ['b']
            },
            'z': {'upsert': {}, 'remove': []}
          },
          'remove': ['y']
        },
        (v) => v as int);
    expect(next, {
      'x': {'a': 3},
      'z': {},
      'same': {'c': 4}
    });
    expect(next['same'], same(old['same']));
    expect(old['x'], {'a': 1, 'b': 2});
    expect(applyMapPatch(old['x']!, null, (v) => v as int), same(old['x']));
    expect(
        () => applyMapPatch(
            old['x']!,
            {
              'remove': ['a'],
              'upsert': {'': 9}
            },
            (v) => v as int),
        throwsFormatException);
    expect(old['x']!['a'], 1);
  });
}
