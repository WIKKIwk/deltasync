import 'dart:convert';
import 'sequence.dart';

typedef RowData = Map<String, dynamic>;

void _require(bool ok) {
  if (!ok) throw const FormatException('Invalid DeltaSync frame');
}

dynamic _freeze(dynamic value) {
  if (value is List) return List.unmodifiable(value.map(_freeze));
  if (value is Map<String, dynamic>) {
    return Map<String, dynamic>.unmodifiable(
        value.map((k, v) => MapEntry(k, _freeze(v))));
  }
  return value;
}

Map<String, dynamic> _map(dynamic value) {
  if (value is! Map<String, dynamic>) {
    throw const FormatException('Object expected');
  }
  return value;
}

List<String> _ids(dynamic value) {
  if (value is! List || value.any((v) => v is! String || v.isEmpty)) {
    throw const FormatException('Invalid IDs');
  }
  return List<String>.from(value);
}

/// Immutable ordered data. A non-live view may be restored or disconnected.
class DeltaView {
  final List<RowData> rows;
  final RowData cursor;
  final bool live;
  int get revision => cursor['rev'] as int;
  DeltaView._(this.rows, this.cursor, this.live);
  DeltaView disconnected() => DeltaView._(rows, cursor, false);
  String encode() => jsonEncode({'v': 1, 'cursor': cursor, 'rows': rows});
  String get hello => jsonEncode({'v': 1, 'cursor': cursor});

  /// Apply all missed changes together. Failure leaves [previous] untouched.
  static DeltaView decode(String message, {DeltaView? previous}) {
    final frame = _map(jsonDecode(message));
    final cursor = _map(frame['cursor']);
    final epoch = cursor['epoch'];
    final rev = cursor['rev'];
    _require(frame['v'] == 1 &&
        epoch is List &&
        epoch.length == 4 &&
        epoch.every((n) => n is int && n >= 0 && n <= 0xffffffff) &&
        rev is int &&
        rev >= 0);
    final nextCursor = _freeze(cursor) as RowData;
    if (frame.containsKey('rows')) {
      final rows = frame['rows'];
      if (rows is! List || frame.containsKey('changes')) {
        throw const FormatException('Invalid snapshot');
      }
      final seen = <String>{};
      final frozen = <RowData>[];
      for (final row in rows) {
        final id = _map(row)['id'];
        _require(id is String && id.isNotEmpty && seen.add(id));
        frozen.add(_freeze(row) as RowData);
      }
      return DeltaView._(List.unmodifiable(frozen), nextCursor, true);
    }
    final changes = frame['changes'];
    if (previous == null ||
        changes is! List ||
        frame['base'] != previous.revision ||
        jsonEncode(previous.cursor['epoch']) != jsonEncode(epoch) ||
        rev != previous.revision + changes.length) {
      throw const FormatException('Unproven DeltaSync cursor');
    }
    if (changes.isEmpty) return DeltaView._(previous.rows, nextCursor, true);
    final byId = {for (final row in previous.rows) row['id'] as String: row};
    var ids = byId.keys.toList();
    for (final raw in changes) {
      final change = _map(raw);
      _require(change.isNotEmpty &&
          change.keys.every(const {
            'set',
            'unset',
            'remove',
            'add',
            'order',
            'edit'
          }.contains));
      if (change.containsKey('remove')) {
        for (final id in _ids(change['remove'])) {
          _require(byId.remove(id) != null);
        }
      }
      if (change.containsKey('add')) {
        _map(change['add']).forEach((id, row) {
          _require(
              id.isNotEmpty && !byId.containsKey(id) && _map(row)['id'] == id);
          byId[id] = _freeze(row) as RowData;
        });
      }
      final sets =
          change.containsKey('set') ? _map(change['set']) : <String, dynamic>{};
      final unsets = change.containsKey('unset')
          ? _map(change['unset'])
          : <String, dynamic>{};
      for (final id in {...sets.keys, ...unsets.keys}) {
        _require(byId.containsKey(id));
        final row = Map.of(byId[id]!);
        if (unsets.containsKey(id)) {
          final fields = unsets[id];
          if (fields is! List) throw const FormatException('Fields expected');
          for (final field in fields) {
            _require(
                field is String && field != 'id' && row.containsKey(field));
            row.remove(field);
          }
        }
        if (sets.containsKey(id)) {
          final values = _map(sets[id]);
          _require(!values.containsKey('id'));
          values.forEach((key, value) => row[key] = _freeze(value));
        }
        byId[id] = Map.unmodifiable(row);
      }
      if (change.containsKey('edit')) {
        _require(!change.containsKey('order'));
        ids = applySequenceEdit(ids, change['edit']);
      } else if (change.containsKey('order')) {
        ids = _ids(change['order']);
      }
      _require(ids.length == byId.length &&
          ids.toSet().length == ids.length &&
          ids.every(byId.containsKey));
    }
    return DeltaView._(
        List.unmodifiable(ids.map((id) => byId[id]!)), nextCursor, true);
  }
}
