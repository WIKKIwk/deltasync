import 'dart:convert';
import 'dart:typed_data';
import 'package:crypto/crypto.dart';
import 'package:deltasync/src/checksum.dart'
    if (dart.library.ffi) 'package:deltasync/src/checksum_native.dart';
import 'package:test/test.dart';

void main() {
  test(
      'checkpoint digests equal the existing format at both dispatch boundaries',
      () {
    final data = Uint8List(4 * 1024 * 1024 + 3);
    for (var i = 0; i < data.length; i++) {
      data[i] = (i * 37 + 11) & 255;
    }
    for (final n in [0, 65535, 65536, 65537, 1605632, 4194304, 4194305]) {
      final view = Uint8List.sublistView(data, 1, n + 1);
      expect(checkpointDigest(view), sha256.convert(view).toString(),
          reason: 'size $n');
    }
  });
  test('multibyte checkpoint corruption changes the verified digest', () {
    final text = 'ўзбек😀' * 5000;
    final bytes = utf8.encode(text);
    final digest = checkpointDigest(bytes);
    expect(digest, sha256.convert(bytes).toString());
    bytes[bytes.length - 1] ^= 1;
    expect(checkpointDigest(bytes), isNot(digest));
  });
}
