part of 'view.dart';

// A checkpoint has dense, ordered slots. Populate its pages in order, then
// distribute keys directly to the leaves of the normal copy-on-write index.
// No temporary index or previous snapshot is retained after publication.
class _SnapshotBuilder {
  final _index = _RowIndex();
  final _keys = <_Key>[];
  late List<Object?> _leaf;

  void add(String id, RowData row) {
    final slot = _keys.length;
    final offset = slot & _mask;
    // Dense snapshot slots are private until finish(). Descend only when
    // starting a new leaf. Published updates still use copy-on-write.
    if (offset == 0) {
      _index._grow(slot);
      var page = _index._slots;
      while (page.shift != 0) {
        final i = (slot >>> page.shift) & _mask;
        page = (page.items[i] ??= _Slots(_index._owner, page.shift - _bits))
            as _Slots;
      }
      _leaf = page.items;
    }
    _leaf[offset] = row;
    _keys.add(_Key(id, slot));
  }

  _Rows finish() {
    final count = _keys.length;
    if (count == 0) return _Rows(_Order(null), _index);
    // Choose whole radix levels, keeping leaves small for future edits.
    var width = 1;
    while (count > width * _width * 2) {
      width *= _width;
    }
    final pages = List<_Page?>.filled(width, null);
    for (final key in _keys) {
      final i = key.id.hashCode & (width - 1);
      pages[i] = _seed(pages[i], _index._owner, key);
    }
    // Traversal consumes low hash bits first. Fold the high bits first,
    // reusing the front of the leaf array for each set of parent pages.
    while (width > 1) {
      width = width >>> _bits;
      for (var i = 0; i < width; i++) {
        final branch = _Branch(_index._owner);
        for (var j = 0; j < _width; j++) {
          branch.children[j] = pages[i + j * width];
        }
        pages[i] = branch;
      }
    }
    _index
      .._root = pages.first
      .._next = count
      ..length = count;
    return _Rows(_Order.from(_keys), _index);
  }
}

// Each decode gets a fresh owner token. Only pages touched by this batch
// are copied. Tokens never point back to an older view or to the index.
class _RowIndex {
  final _owner = Object();
  _Page? _root;
  _Slots _slots;
  int _next = 0;
  _Vacancy? _free;
  int length = 0;

  _RowIndex() : _slots = _Slots(Object());
  _RowIndex.fork(_RowIndex base)
      : _root = base._root,
        _slots = base._slots,
        _next = base._next,
        _free = base._free,
        length = base.length;

  _Key? key(String id) {
    var page = _root;
    var hash = id.hashCode;
    while (page is _Branch) {
      page = page.children[hash & _mask];
      hash = hash >>> _bits;
    }
    if (page is _SmallBucket) return page.lookup(id);
    return (page as _Bucket?)?.rows[id];
  }

  bool containsKey(String id) => key(id) != null;

  RowData at(_Key key) => _slots.read(key.slot);

  _Key add(String id, RowData row) {
    _require(!containsKey(id));
    final entry = _allocate(id, row);
    _root = _write(_root, id.hashCode, 0, id, entry);
    return entry;
  }

  void _grow(int slot) {
    if (slot == _slots.capacity) {
      _slots = _Slots(_owner, _slots.shift + _bits)..items[0] = _slots;
    }
  }

  _Key _allocate(String id, RowData row) {
    final slot = _free?.slot ?? _next++;
    _free = _free?.next;
    _grow(slot);
    final entry = _Key(id, slot);
    update(entry, row);
    return entry;
  }

  void update(_Key key, RowData row) {
    _slots = _slots.write(_owner, key.slot, row);
  }

  void remove(String id) {
    final entry = key(id);
    if (entry == null) throw const FormatException('Unknown row');
    _root = _write(_root, id.hashCode, 0, id, null);
    if (length == 0) {
      _slots = _Slots(_owner);
      _next = 0;
      _free = null;
    } else {
      _slots = _slots.write(_owner, entry.slot, null);
      _free = _Vacancy(entry.slot, _free);
    }
  }

  _Page? _write(_Page? page, int hash, int shift, String id, _Key? value) {
    if (page is _Branch) {
      final branch = page.owner == _owner ? page : _Branch.copy(_owner, page);
      final slot = (hash >>> shift) & _mask;
      final child =
          _write(branch.children[slot], hash, shift + _bits, id, value);
      branch.children[slot] = child;
      if (child == null && branch.children.every((c) => c == null)) return null;
      return branch;
    }

    final bucket = switch (page) {
      null => _Bucket(_owner),
      _SmallBucket() => page.expand(_owner),
      _Bucket() => page.owner == _owner ? page : _Bucket.copy(_owner, page),
      _Branch() => throw StateError('Expected leaf'),
    };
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

// A large snapshot normally has only a few IDs at each leaf. Build short
// immutable lists directly. Bound lookups and promote to a map on overflow
// or the first membership edit. Updating a field never expands the leaf.
class _SmallBucket extends _Page {
  final _Key key;
  final _SmallBucket? next;
  _SmallBucket(super.owner, this.key, this.next);

  _Key? lookup(String id) {
    for (_SmallBucket? item = this; item != null; item = item.next) {
      if (item.key.id == id) return item.key;
    }
    return null;
  }

  _Bucket expand(Object owner) {
    final bucket = _Bucket(owner);
    for (_SmallBucket? item = this; item != null; item = item.next) {
      bucket.rows[item.key.id] = item.key;
    }
    return bucket;
  }
}

_Page _seed(_Page? page, Object owner, _Key key) {
  if (page == null) return _SmallBucket(owner, key, null);
  if (page is _SmallBucket) {
    var count = 0;
    for (_SmallBucket? item = page; item != null; item = item.next) {
      _require(item.key.id != key.id);
      count++;
    }
    if (count < 8) return _SmallBucket(owner, key, page);
    page = page.expand(owner);
  }
  final bucket = page as _Bucket;
  final before = bucket.rows.length;
  bucket.rows[key.id] = key;
  _require(bucket.rows.length != before);
  return bucket;
}

class _Bucket extends _Page {
  final Map<String, _Key> rows;
  _Bucket(super.owner) : rows = {};
  _Bucket.copy(super.owner, _Bucket base) : rows = Map.of(base.rows);
}

class _Branch extends _Page {
  final List<_Page?> children;
  _Branch(super.owner) : children = List.filled(_width, null);
  _Branch.copy(super.owner, _Branch base)
      : children = List.of(base.children, growable: false);
}

// Locations stay stable across moves. Sequential UI and serialization reads
// go straight to a dense page, without a string lookup per row.
class _Key {
  final String id;
  final int slot;
  _Key(this.id, this.slot);
}

class _Vacancy {
  final int slot;
  final _Vacancy? next;
  _Vacancy(this.slot, this.next);
}

class _Slots {
  final Object owner;
  final int shift;
  final List<Object?> items;

  _Slots(this.owner, [this.shift = 0]) : items = List.filled(_width, null);
  _Slots.copy(this.owner, _Slots base)
      : shift = base.shift,
        items = List.of(base.items, growable: false);

  int get capacity => 1 << (shift + _bits);

  RowData read(int slot) {
    var page = this;
    while (page.shift != 0) {
      page = page.items[(slot >>> page.shift) & _mask] as _Slots;
    }
    return page.items[slot & _mask] as RowData;
  }

  _Slots write(Object token, int slot, RowData? row) {
    final page = token == owner ? this : _Slots.copy(token, this);
    final offset = (slot >>> shift) & _mask;
    if (shift == 0) {
      page.items[offset] = row;
    } else {
      final child =
          page.items[offset] as _Slots? ?? _Slots(token, shift - _bits);
      page.items[offset] = child.write(token, slot, row);
    }
    return page;
  }
}

// Indexed access stays lazy. A previous DeltaView retains its own root.
class _Rows extends ListBase<RowData> {
  final _Order ids;
  final _RowIndex index;
  late final List<RowData> readOnly = UnmodifiableListView(this);
  // Only enabled when this view is used for persistence.
  List<_Step>? trail;
  _Rows(this.ids, this.index);

  @override
  int get length => ids.length;
  @override
  RowData operator [](int i) => index.at(ids[i]);
  @override
  void operator []=(int i, RowData value) =>
      throw UnsupportedError('Read-only');
  @override
  set length(int value) => throw UnsupportedError('Read-only');
}
