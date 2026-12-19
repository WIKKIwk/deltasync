import 'dart:typed_data';
import 'package:crypto/crypto.dart';

/// Checkpoint format uses the same digest on every platform.
String checkpointDigest(Uint8List input) => sha256.convert(input).toString();
