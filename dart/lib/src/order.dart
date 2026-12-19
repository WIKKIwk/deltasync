part of 'view.dart';

// Immutable AVL rope. A range edit reuses whole subtrees and copies only
// boundary leaves and the paths used to rebalance them.
const _leafSize = 128;

class _Order {
  final _Tree? root;
  _Order(this.root);
  _Order.from(List<_Key> keys) : root = _build(keys, 0, keys.length);

  int get length => root?.length ?? 0;
  late final String hash = _fingerprint();

  String _fingerprint() {
    final digest = Fingerprint();
    root?.appendHash(digest);
    return digest.hex;
  }

  // Sequential readers (including jsonEncode) hit the same leaf repeatedly.
  _Leaf? _recent;
  int _start = 0;
  _Key operator [](int i) {
    RangeError.checkValidIndex(i, this, 'index', length);
    final recent = _recent;
    if (recent != null && i >= _start && i < _start + recent.length) {
      return recent.keys[i - _start];
    }
    var node = root!;
    var position = i;
    while (node is _Pair) {
      if (position < node.left.length) {
        node = node.left;
      } else {
        position -= node.left.length;
        node = node.right;
      }
    }
    _start = i - position;
    _recent = node as _Leaf;
    return node.keys[position];
  }

  _Order edit(
      Object? raw, _RowIndex index, Set<String> removed, Set<String> added) {
    _Tree? next;
    final copies = <(int, int)>[];
    final skipped = {...removed};
    final literals = <String>{};
    final expected = readSequenceEdit(raw, length, hash, (start, count) {
      copies.add((start, start + count));
      next = _join(next, root!.slice(start, start + count));
    }, (ids) {
      final keys = <_Key>[];
      for (final id in ids) {
        final key = index.key(id);
        if (key == null || !literals.add(id)) {
          throw const FormatException('Invalid literal ID');
        }
        if (!added.contains(id)) skipped.add(id);
        keys.add(key);
      }
      next = _join(next, _build(keys, 0, keys.length));
    });
    // A valid base is already unique. Prove disjoint copy ranges, then check
    // only gaps: each omitted old ID must be removed or reinserted literally.
    _require(literals.containsAll(added));
    copies.sort((a, b) => a.$1.compareTo(b.$1));
    var end = 0;
    void gap(int until) {
      _require(until >= end && until - end <= skipped.length);
      while (end < until) {
        _require(skipped.remove(this[end++].id));
      }
    }

    for (final (start, stop) in copies) {
      gap(start);
      end = stop;
    }
    gap(length);
    final result = _Order(next);
    _require(skipped.isEmpty &&
        result.length == index.length &&
        result.hash == expected);
    return result;
  }
}

sealed class _Tree {
  final int length;
  final int height;
  _Tree(this.length, this.height);
  _Tree slice(int start, int end);
  void _hash(Fingerprint digest);

  // FNV depends on the prefix. Only reuse a subtree result with the exact
  // incoming state. An early move can still require hashing the whole suffix.
  // A journal can move a range out and back. Keep two verified prefix
  // states per immutable subtree to avoid rescanning the same suffix.
  (int, int)? _input, _priorInput;
  late (int, int) _output, _priorOutput;
  void appendHash(Fingerprint digest) {
    final start = digest.state;
    if (_input == start) {
      digest.state = _output;
    } else if (_priorInput == start) {
      digest.state = _priorOutput;
    } else {
      _hash(digest);
      if (_input != null) {
        _priorInput = _input;
        _priorOutput = _output;
      }
      _input = start;
      _output = digest.state;
    }
  }
}

class _Leaf extends _Tree {
  final List<_Key> keys;
  _Leaf(this.keys) : super(keys.length, 1);

  @override
  _Tree slice(int start, int end) =>
      start == 0 && end == length ? this : _Leaf(keys.sublist(start, end));

  @override
  void _hash(Fingerprint digest) {
    for (final key in keys) {
      digest.add(key.id);
    }
  }
}

class _Pair extends _Tree {
  final _Tree left, right;
  _Pair(this.left, this.right)
      : super(left.length + right.length, 1 + max(left.height, right.height));

  @override
  _Tree slice(int start, int end) {
    if (start == 0 && end == length) return this;
    final split = left.length;
    if (end <= split) return left.slice(start, end);
    if (start >= split) return right.slice(start - split, end - split);
    return _join(left.slice(start, split), right.slice(0, end - split))!;
  }

  @override
  void _hash(Fingerprint digest) {
    left.appendHash(digest);
    right.appendHash(digest);
  }
}

_Tree? _build(List<_Key> keys, int start, int end) {
  if (start == end) return null;
  if (end - start <= _leafSize) return _Leaf(keys.sublist(start, end));
  final mid = (start + end) ~/ 2;
  return _Pair(_build(keys, start, mid)!, _build(keys, mid, end)!);
}

_Tree? _join(_Tree? a, _Tree? b) {
  if (a == null) return b;
  if (b == null) return a;
  if (a.height > b.height + 1) {
    a as _Pair;
    return _balance(a.left, _join(a.right, b)!);
  }
  if (b.height > a.height + 1) {
    b as _Pair;
    return _balance(_join(a, b.left)!, b.right);
  }
  if (a is _Leaf && b is _Leaf && a.length + b.length <= _leafSize) {
    return _Leaf([...a.keys, ...b.keys]);
  }
  return _Pair(a, b);
}

_Tree _balance(_Tree a, _Tree b) {
  if (a.height > b.height + 1) {
    a as _Pair;
    if (a.left.height >= a.right.height) {
      return _Pair(a.left, _Pair(a.right, b));
    }
    final mid = a.right as _Pair;
    return _Pair(_Pair(a.left, mid.left), _Pair(mid.right, b));
  }
  if (b.height > a.height + 1) {
    b as _Pair;
    if (b.right.height >= b.left.height) {
      return _Pair(_Pair(a, b.left), b.right);
    }
    final mid = b.left as _Pair;
    return _Pair(_Pair(a, mid.left), _Pair(mid.right, b.right));
  }
  return _Pair(a, b);
}
