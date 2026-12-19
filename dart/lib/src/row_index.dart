part of 'view.dart';

// Each decode gets a fresh owner token. Only pages touched by this batch
// are copied. Tokens never point back to an older view or to the index.
class _RowIndex {
  final _owner = Object();
  _Page? _root;
  int length = 0;

  _RowIndex();
  _RowIndex.fork(_RowIndex base)
      : _root = base._root,
        length = base.length;

  RowData? operator [](String id) {
    var page = _root;
    var hash = id.hashCode;
    while (page is _Branch) {
      page = page.children[hash & _mask];
      hash = hash >>> _bits;
    }
    return (page as _Bucket?)?.rows[id];
  }

  bool containsKey(String id) => this[id] != null;

  void put(String id, RowData value) {
    _root = _write(_root, id.hashCode, 0, id, value);
  }

  void remove(String id) {
    _require(containsKey(id));
    _root = _write(_root, id.hashCode, 0, id, null);
  }

  _Page? _write(_Page? page, int hash, int shift, String id, RowData? value) {
    if (page is _Branch) {
      final branch = page.owner == _owner ? page : _Branch.copy(_owner, page);
      final slot = (hash >>> shift) & _mask;
      final child =
          _write(branch.children[slot], hash, shift + _bits, id, value);
      branch.children[slot] = child;
      if (child == null && branch.children.every((c) => c == null)) return null;
      return branch;
    }

    final bucket = page == null
        ? _Bucket(_owner)
        : page.owner == _owner
            ? page as _Bucket
            : _Bucket.copy(_owner, page as _Bucket);
    final rows = bucket.rows;
    if (value == null) {
      rows.remove(id);
      length--;
      return rows.isEmpty ? null : bucket;
    }
    final before = rows.length;
    rows[id] = value;
    length += rows.length - before;
    // Keep full keys in buckets, including when hash codes collide.
    if (rows.length <= _width || shift >= 30) return bucket;
    final branch = _Branch(_owner);
    rows.forEach((key, row) {
      final slot = (key.hashCode >>> shift) & _mask;
      final child = branch.children[slot] ??= _Bucket(_owner);
      (child as _Bucket).rows[key] = row;
    });
    return branch;
  }
}

const _bits = 5;
const _width = 1 << _bits;
const _mask = _width - 1;

sealed class _Page {
  final Object owner;
  _Page(this.owner);
}

class _Bucket extends _Page {
  final Map<String, RowData> rows;
  _Bucket(super.owner) : rows = {};
  _Bucket.copy(super.owner, _Bucket base) : rows = Map.of(base.rows);
}

class _Branch extends _Page {
  final List<_Page?> children;
  _Branch(super.owner) : children = List.filled(_width, null);
  _Branch.copy(super.owner, _Branch base)
      : children = List.of(base.children, growable: false);
}

// Indexed access stays lazy. A previous DeltaView retains its own root.
class _Rows extends ListBase<RowData> {
  final List<String> ids;
  final _RowIndex index;
  late final List<RowData> readOnly = UnmodifiableListView(this);
  _Rows(this.ids, this.index);

  @override
  int get length => ids.length;
  @override
  RowData operator [](int i) => index[ids[i]]!;
  @override
  void operator []=(int i, RowData value) =>
      throw UnsupportedError('Read-only');
  @override
  set length(int value) => throw UnsupportedError('Read-only');
}
