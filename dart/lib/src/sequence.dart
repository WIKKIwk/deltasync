import 'dart:convert';

// Two 32-bit limbs keep the v1 FNV-1a fingerprint identical on VM and web.
class Fingerprint {
  int _high = 0xcbf29ce4;
  int _low = 0x84222325;

  (int, int) get state => (_high, _low);
  set state((int, int) value) {
    _high = value.$1;
    _low = value.$2;
  }

  void _byte(int value) {
    _low = (_low ^ value).toUnsigned(32);
    final product = _low * 0x1b3;
    _high =
        (_high * 0x1b3 + (product ~/ 0x100000000) + (_low & 0x00ffffff) * 0x100)
            .toUnsigned(32);
    _low = product.toUnsigned(32);
  }

  void add(String value) {
    for (var i = 0; i < value.length; i++) {
      final c = value.codeUnitAt(i);
      if (c < 128) {
        _byte(c);
      } else {
        for (final b in utf8.encode(value.substring(i))) {
          _byte(b);
        }
        break;
      }
    }
    _byte(0xff);
  }

  String get hex =>
      _high.toRadixString(16).padLeft(8, '0') +
      _low.toRadixString(16).padLeft(8, '0');
}

String sequenceFingerprint(List<String> values) {
  final hash = Fingerprint();
  for (final value in values) {
    hash.add(value);
  }
  return hash.hex;
}

// Parse the wire format once. Callers can splice immutable subtrees or
// materialize a plain list. Validate sizes before accessing any range.
String readSequenceEdit(
    Object? raw,
    int oldLength,
    String baseHash,
    void Function(int start, int count) copy,
    void Function(List<String>) insert) {
  if (raw is! Map ||
      raw['base_len'] is! int ||
      raw['base_len'] != oldLength ||
      raw['base_hash'] != baseHash ||
      raw['len'] is! int ||
      (raw['len'] as int) < 0 ||
      raw['hash'] is! String ||
      raw['ops'] is! List) {
    throw const FormatException('invalid sequence edit baseline');
  }
  var remaining = raw['len'] as int;
  for (final op in raw['ops'] as List) {
    if (op is! List || op.isEmpty || op[0] is! int) {
      throw const FormatException('invalid sequence edit operation');
    }
    if (op[0] == 0 && op.length == 3 && op[1] is int && op[2] is int) {
      final start = op[1] as int;
      final count = op[2] as int;
      if (start < 0 ||
          count <= 0 ||
          count > oldLength - start ||
          count > remaining) {
        throw const FormatException('sequence edit range out of bounds');
      }
      remaining -= count;
      copy(start, count);
    } else if (op[0] == 1 && op.length == 2 && op[1] is List) {
      final ids = op[1] as List;
      if (ids.isEmpty ||
          ids.length > remaining ||
          ids.any((v) => v is! String || v.isEmpty)) {
        throw const FormatException('invalid sequence edit insertion');
      }
      remaining -= ids.length;
      insert(ids.cast<String>());
    } else {
      throw const FormatException('unknown sequence edit operation');
    }
  }
  if (remaining != 0) throw const FormatException('sequence length mismatch');
  return raw['hash'] as String;
}

/// Materialize a validated edit without mutating the previous list.
List<String> applySequenceEdit(List<String> before, Object? raw) {
  if (before.toSet().length != before.length) {
    throw const FormatException('duplicate IDs in baseline');
  }
  final result = <String>[];
  final seen = <String>{};
  void add(String id) {
    // Reject repeated copy ranges before they can expand the entire result.
    if (id.isEmpty || !seen.add(id)) {
      throw const FormatException('invalid sequence edit identity');
    }
    result.add(id);
  }

  final hash = readSequenceEdit(raw, before.length, sequenceFingerprint(before),
      (start, count) {
    for (var i = start; i < start + count; i++) {
      add(before[i]);
    }
  }, (ids) => ids.forEach(add));
  if (sequenceFingerprint(result) != hash) {
    throw const FormatException('sequence edit result mismatch');
  }
  return result;
}
