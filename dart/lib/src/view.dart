import 'dart:collection';
import 'dart:convert';
import 'dart:math' show max;
import 'sequence.dart';

part 'checkpoint.dart';
part 'journal.dart';
part 'order.dart';
part 'row_index.dart';

typedef RowData = Map<String, dynamic>;

void _require(bool ok) {
  if (!ok) throw const FormatException('Invalid DeltaSync frame');
}

// Only called on private jsonDecode output. Wrap its containers directly,
// recursively protecting nested data before any view can escape.
dynamic _freeze(dynamic value) {
  if (value is List) {
    for (var i = 0; i < value.length; i++) {
      value[i] = _freeze(value[i]);
    }
    return UnmodifiableListView<dynamic>(value);
  }
  if (value is RowData) {
    value.forEach((key, child) {
      if (child is Map || child is List) value[key] = _freeze(child);
    });
    return UnmodifiableMapView<String, dynamic>(value);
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

// Keep only wire messages between flushes. Owner tokens identify an exact
// branch even if two independent snapshots have identical server cursors.
// Neither the tokens nor the messages retain old row indexes.
typedef _Step = ({Object base, String message, _Column? column});

Object trackForCache(DeltaView view) {
  view._state.trail ??= const [];
  return view._state.index._owner;
}

void cacheCommitted(DeltaView view) => view._state.trail = const [];

void _track(_Rows previous, _Rows next, String message, List changes) {
  final trail = previous.trail;
  if (trail == null) return;
  // Bound transient storage if the app stops saving or the disk stalls.
  var units = message.length;
  var first = trail.length;
  while (first > 0 && trail.length - first < 255) {
    units += trail[first - 1].message.length;
    if (units > 512 * 1024) break;
    first--;
  }
  next.trail = [
    ...trail.skip(first),
    if (message.length <= 512 * 1024)
      (base: previous.index._owner, message: message, column: _column(changes)),
  ];
}

String _snapshotId(dynamic id) {
  if (id is! String || id.isEmpty) {
    throw const FormatException('Invalid snapshot ID');
  }
  return id;
}

RowData _checkedCursor(dynamic version, dynamic raw) {
  final cursor = _map(raw);
  final epoch = cursor['epoch'];
  final rev = cursor['rev'];
  _require(version == 1 &&
      epoch is List &&
      epoch.length == 4 &&
      epoch.every((n) => n is int && n >= 0 && n <= 0xffffffff) &&
      rev is int &&
      rev >= 0);
  return _freeze(cursor) as RowData;
}

/// Immutable ordered data. A non-live view may be restored or disconnected.
class DeltaView {
  final _Rows _state;
  List<RowData> get rows => _state.readOnly;
  final RowData cursor;
  final bool live;
  int get revision => cursor['rev'] as int;
  DeltaView._(this._state, this.cursor, this.live);
  DeltaView disconnected() => DeltaView._(_state, cursor, false);
  String encode() => jsonEncode({'v': 1, 'cursor': cursor, 'rows': rows});
  String get hello => jsonEncode({'v': 1, 'cursor': cursor, 'set_many': true});

  /// Apply all missed changes together. Failure leaves [previous] untouched.
  static DeltaView decode(String message, {DeltaView? previous}) {
    final frame = _map(jsonDecode(message));
    final nextCursor = _checkedCursor(frame['v'], frame['cursor']);
    final epoch = nextCursor['epoch'];
    final rev = nextCursor['rev'];
    if (frame.containsKey('rows')) {
      final rows = frame['rows'];
      if (rows is! List || frame.containsKey('changes')) {
        throw const FormatException('Invalid snapshot');
      }
      final builder = _SnapshotBuilder();
      for (final row in rows) {
        final id = _snapshotId(_map(row)['id']);
        builder.add(id, _freeze(row) as RowData);
      }
      return DeltaView._(builder.finish(), nextCursor, true);
    }
    final changes = frame['changes'];
    if (previous == null ||
        changes is! List ||
        frame['base'] != previous.revision ||
        !_sameEpoch(previous, epoch) ||
        rev != previous.revision + changes.length) {
      throw const FormatException('Unproven DeltaSync cursor');
    }
    if (changes.isEmpty) return DeltaView._(previous._state, nextCursor, true);
    final byId = _RowIndex.fork(previous._state.index);
    var ids = previous._state.ids;
    for (final raw in changes) {
      final change = _map(raw);
      // One shared patch, applied atomically to distinct existing rows.
      // A malformed group cannot be combined with order or membership edits.
      if (change.containsKey('set_many')) {
        final group = _map(change['set_many']);
        final targets = _ids(group['ids']);
        final fields = _map(group['fields']);
        _require(change.length == 1 &&
            group.length == 2 &&
            targets.length >= 2 &&
            fields.isNotEmpty &&
            !fields.containsKey('id'));
        final patch = _freeze(fields) as RowData;
        final seen = <String>{};
        for (final id in targets) {
          final key = byId.key(id);
          if (key == null || !seen.add(id)) {
            throw const FormatException('Invalid batch target');
          }
          byId.update(
              key, UnmodifiableMapView(Map.of(byId.at(key))..addAll(patch)));
        }
        continue;
      }
      _require(change.isNotEmpty &&
          change.keys.every(const {
            'set',
            'unset',
            'remove',
            'add',
            'order',
            'edit'
          }.contains));
      final removed = <String>{};
      if (change.containsKey('remove')) {
        for (final id in _ids(change['remove'])) {
          _require(removed.add(id) && byId.containsKey(id));
        }
      }
      final added = <String>{};
      if (change.containsKey('add')) {
        _map(change['add']).forEach((id, row) {
          _require(id.isNotEmpty && _map(row)['id'] == id);
          final frozen = _freeze(row) as RowData;
          if (removed.remove(id)) {
            byId.update(byId.key(id)!, frozen);
          } else {
            byId.add(id, frozen);
            added.add(id);
          }
        });
      }
      for (final id in removed) {
        byId.remove(id);
      }
      final sets =
          change.containsKey('set') ? _map(change['set']) : <String, dynamic>{};
      final unsets = change.containsKey('unset')
          ? _map(change['unset'])
          : <String, dynamic>{};
      for (final id in {...sets.keys, ...unsets.keys}) {
        final key = byId.key(id);
        if (key == null) throw const FormatException('Unknown row');
        final row = Map.of(byId.at(key));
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
        byId.update(key, UnmodifiableMapView(row));
      }
      if (change.containsKey('edit')) {
        _require(!change.containsKey('order'));
        ids = ids.edit(change['edit'], byId, removed, added);
      } else if (change.containsKey('order')) {
        final order = _ids(change['order']);
        _require(order.length == byId.length &&
            order.toSet().length == order.length);
        ids = _Order.from([
          for (final id in order)
            byId.key(id) ?? (throw const FormatException('Unknown row'))
        ]);
      } else {
        _require(removed.isEmpty && added.isEmpty);
      }
    }
    final state = _Rows(ids, byId);
    _track(previous._state, state, message, changes);
    return DeltaView._(state, nextCursor, true);
  }
}
