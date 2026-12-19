part of 'view.dart';

// Disk only. Each block holds an ordered field list and flat row values.
// Bounded blocks let the GC release old data as live rows are replaced.
const _blockRows = 128;

String encodeCheckpoint(DeltaView view) {
  final rows = view.rows;
  if (rows.length < 2) return view.encode();
  final blocks = <Object>[1, view.cursor];
  var start = 0;
  while (start < rows.length) {
    final first = rows[start];
    final fields = first.keys.toList(growable: false);
    final values = <dynamic>[];
    var end = start;
    while (end < rows.length && end - start < _blockRows) {
      final row = rows[end];
      if (row.length != fields.length) break;
      var i = 0;
      for (final key in row.keys) {
        if (fields[i] != key) break;
        i++;
      }
      if (i != fields.length) break;
      row.forEach((_, value) => values.add(value));
      end++;
    }
    // For isolated shapes a plain object is smaller than a separate block.
    blocks.add(end == start + 1 ? first : [fields, values]);
    start = end;
  }
  return jsonEncode(blocks);
}

DeltaView decodeCheckpoint(String data) {
  // Existing object snapshots and their journals need no migration.
  if (!data.startsWith('[')) return DeltaView.decode(data);
  final blocks = jsonDecode(data) as List;
  _require(blocks.length >= 3);
  final cursor = _checkedCursor(blocks[0], blocks[1]);
  final index = _RowIndex();
  final ids = <_Key>[];
  for (var b = 2; b < blocks.length; b++) {
    final block = blocks[b];
    if (block is RowData) {
      final id = _snapshotId(block['id']);
      ids.add(index.add(id, _freeze(block) as RowData));
      continue;
    }
    if (block is! List ||
        block.length != 2 ||
        block[0] is! List ||
        block[1] is! List) {
      throw const FormatException('Invalid checkpoint block');
    }
    final fields = block[0] as List;
    final values = block[1] as List;
    final columns = <String, int>{};
    for (final name in fields) {
      if (name is! String) throw const FormatException('Invalid field');
      columns[name] = columns.length;
    }
    final width = columns.length;
    final idColumn = columns['id'];
    if (idColumn == null ||
        width != fields.length ||
        values.isEmpty ||
        values.length % width != 0 ||
        values.length ~/ width > _blockRows) {
      throw const FormatException('Invalid checkpoint columns');
    }
    for (var i = 0; i < values.length; i++) {
      final value = values[i];
      if (value is List || value is Map) values[i] = _freeze(value);
    }
    for (var i = 0; i < values.length; i += width) {
      final id = _snapshotId(values[i + idColumn]);
      ids.add(index.add(id, _BlockRow(columns, values, i)));
    }
  }
  return DeltaView._(_Rows(_Order.from(ids), index), cursor, true);
}

// Expose the same immutable Map interface without materializing a hash
// table per row. An edit uses Map.of just like a live snapshot row.
class _BlockRow extends UnmodifiableMapBase<String, dynamic> {
  final Map<String, int> _columns;
  final List _values;
  final int _offset;
  _BlockRow(this._columns, this._values, this._offset);

  @override
  int get length => _columns.length;
  @override
  Iterable<String> get keys => _columns.keys;
  @override
  bool containsKey(Object? key) => _columns.containsKey(key);
  @override
  dynamic operator [](Object? key) {
    final column = _columns[key];
    return column == null ? null : _values[_offset + column];
  }

  @override
  void forEach(void Function(String key, dynamic value) action) {
    _columns.forEach((key, column) => action(key, _values[_offset + column]));
  }
}
