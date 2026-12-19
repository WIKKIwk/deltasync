import 'dart:ffi';
import 'dart:io';
import 'dart:typed_data';
import 'package:crypto/crypto.dart' show Digest;
import 'checksum.dart' as portable;

// CommonCrypto's single-shot function takes a uint32 byte count and writes
// exactly 32 bytes. The leaf call borrows the typed arrays only for its duration.
@Native<Pointer<Uint8> Function(Pointer<Uint8>, Uint32, Pointer<Uint8>)>(
    symbol: 'CC_SHA256', isLeaf: true)
external Pointer<Uint8> _sha256(
    Pointer<Uint8> data, int count, Pointer<Uint8> output);

final _available = (Platform.isMacOS || Platform.isIOS) &&
    DynamicLibrary.process().providesSymbol('CC_SHA256');

String checkpointDigest(Uint8List input) {
  // Avoid long leaf calls for oversized checkpoints and native dispatch
  // for small ones. Journal lines always use the existing Dart path.
  if (input.length >= 65536 && input.length <= 4 * 1024 * 1024 && _available) {
    final output = Uint8List(32);
    if (_sha256(input.address, input.length, output.address) != nullptr) {
      return Digest(output).toString();
    }
  }
  return portable.checkpointDigest(input);
}
