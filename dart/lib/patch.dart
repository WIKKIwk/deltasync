/// Stateless reducers for typed views with application-managed cursors.
/// Check authorization scope and base revision before applying a patch.
library;

export 'src/sequence.dart' show applySequenceEdit, sequenceFingerprint;

/// Apply removals and decoded updates to a fresh map. A missing patch
/// returns the original map. Decoders must leave published values untouched.
Map<String, T> applyMapPatch<T>(
  Map<String, T> before,
  Object? raw,
  T Function(Object?) decode,
) {
  if (raw == null) return before;
  if (raw is! Map || raw['upsert'] is! Map || raw['remove'] is! List) {
    throw const FormatException('invalid state field patch');
  }
  final result = Map<String, T>.from(before);
  for (final key in raw['remove'] as List) {
    if (key is! String || key.isEmpty) {
      throw const FormatException('invalid removed key');
    }
    result.remove(key);
  }
  for (final entry in (raw['upsert'] as Map).entries) {
    if (entry.key is! String || (entry.key as String).isEmpty) {
      throw const FormatException('invalid updated key');
    }
    result[entry.key as String] = decode(entry.value);
  }
  return result;
}

/// Copy changed scopes and reuse untouched inner maps.
Map<String, Map<String, T>> applyNestedPatch<T>(
  Map<String, Map<String, T>> before,
  Object? raw,
  T Function(Object?) decode,
) {
  if (raw == null) return before;
  if (raw is! Map || raw['scopes'] is! Map || raw['remove'] is! List) {
    throw const FormatException('invalid nested state patch');
  }
  final result = Map<String, Map<String, T>>.from(before);
  for (final key in raw['remove'] as List) {
    if (key is! String || key.isEmpty) {
      throw const FormatException('invalid removed scope');
    }
    result.remove(key);
  }
  for (final entry in (raw['scopes'] as Map).entries) {
    if (entry.key is! String || (entry.key as String).isEmpty) {
      throw const FormatException('invalid updated scope');
    }
    final scope = entry.key as String;
    result[scope] =
        applyMapPatch(before[scope] ?? const {}, entry.value, decode);
  }
  return result;
}
