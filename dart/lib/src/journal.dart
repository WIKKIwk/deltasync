part of 'view.dart';

// Epochs have already passed _checkedCursor on both sides.
bool _sameEpoch(DeltaView view, List epoch) {
  final current = view.cursor['epoch'] as List;
  for (var i = 0; i < 4; i++) {
    if (current[i] != epoch[i]) return false;
  }
  return true;
}

// Recognize one scalar edit per revision after normal wire validation.
// The bounded trail keeps the original frame for mixed batches.
typedef _Column = ({String field, List<Object?> entries});

_Column? _column(List changes) {
  String? field;
  final entries = <Object?>[];
  for (final change in changes) {
    if (change.length != 1) return null;
    final sets = change['set'];
    if (sets is! RowData || sets.length != 1) return null;
    final id = sets.keys.first;
    final patch = sets[id] as RowData;
    if (patch.length != 1) return null;
    final name = patch.keys.first;
    final value = patch[name];
    if (value is Map ||
        value is List ||
        (value is double && !value.isFinite) ||
        (field != null && field != name)) {
      return null;
    }
    field = name;
    entries
      ..add(id)
      ..add(value);
  }
  return field == null ? null : (field: field, entries: entries);
}

String? journalSince(DeltaView view, Object token) {
  if (identical(view._state.index._owner, token)) return '[]';
  final trail = view._state.trail;
  if (trail == null) return null;
  final start = trail.indexWhere((s) => identical(s.base, token));
  if (start < 0) return null;
  final steps = trail.skip(start);
  final field = trail[start].column?.field;
  if (field == null || steps.any((s) => s.column?.field != field)) {
    return jsonEncode([for (final s in steps) s.message]);
  }
  // Disk only: [base revision, end cursor, shared field, id, value, ...].
  // Keep duplicates in order so every edit still advances one revision.
  final data = <Object?>[0, view.cursor, field];
  for (final s in steps) {
    data.addAll(s.column!.entries);
  }
  data[0] = view.revision - (data.length - 3) ~/ 2;
  return jsonEncode(data);
}

DeltaView replayJournal(DeltaView previous, String payload) {
  final data = jsonDecode(payload);
  if (data is! List) throw const FormatException('Invalid journal');
  if (data.isEmpty || data.first is String) {
    var next = previous;
    for (final frame in data) {
      if (frame is! String) throw const FormatException('Invalid frame');
      next = DeltaView.decode(frame, previous: next);
    }
    return next;
  }
  _require(data.length >= 5 &&
      data.length.isOdd &&
      data[0] is int &&
      data[0] == previous.revision);
  final cursor = _checkedCursor(1, data[1]);
  final field = data[2];
  _require(_sameEpoch(previous, cursor['epoch']) &&
      cursor['rev'] == previous.revision + (data.length - 3) ~/ 2 &&
      field is String &&
      field != 'id');
  final index = _RowIndex.fork(previous._state.index);
  for (var i = 3; i < data.length; i += 2) {
    final key = index.key(_snapshotId(data[i]));
    final value = data[i + 1];
    if (key == null ||
        value is List ||
        value is Map ||
        (value is double && !value.isFinite)) {
      throw const FormatException('Invalid journal edit');
    }
    final row = Map.of(index.at(key));
    row[field] = value;
    index.update(key, UnmodifiableMapView(row));
  }
  return DeltaView._(_Rows(previous._state.ids, index), cursor, true);
}
