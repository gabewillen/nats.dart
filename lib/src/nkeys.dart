import 'dart:convert';
import 'dart:typed_data';

import 'package:cryptography/cryptography.dart';
import 'package:base32/base32.dart';

class NKeys {
  static Future<String> sign(String seed, String nonce) async {
    var seedBytes = _decodeSeed(seed);

    final algorithm = Ed25519();
    final keyPair = await algorithm.newKeyPairFromSeed(seedBytes);

    final signature = await algorithm.sign(
      Uint8List.fromList(utf8.encode(nonce)),
      keyPair: keyPair,
    );

    return base64Url.encode(signature.bytes).replaceAll('=', '');
  }

  static Future<String> publicKey(String seed) async {
    var seedBytes = _decodeSeed(seed);

    final algorithm = Ed25519();
    final keyPair = await algorithm.newKeyPairFromSeed(seedBytes);
    final pubKey = await keyPair.extractPublicKey();

    int prefix = _getPubPrefix(seed);

    var payload = <int>[prefix];
    payload.addAll(pubKey.bytes);

    var crc = _crc16(Uint8List.fromList(payload));
    payload.add(crc & 0xFF);
    payload.add((crc >> 8) & 0xFF);

    return base32.encode(Uint8List.fromList(payload)).replaceAll('=', '');
  }

  static Uint8List _decodeSeed(String seedStr) {
    // Ensure padding
    var padded = seedStr;
    while (padded.length % 8 != 0) padded += '=';

    Uint8List decoded;
    try {
      decoded = Uint8List.fromList(base32.decode(padded));
    } catch (e) {
      throw FormatException("Invalid NKey encoding");
    }

    if (decoded.length < 4) {
      // Min length?
      throw FormatException("Invalid NKey length");
    }

    // Validate CRC
    var payload = decoded.sublist(0, decoded.length - 2);
    var checksum = decoded.sublist(decoded.length - 2);
    var checksumVal = checksum[0] | (checksum[1] << 8);

    if (_crc16(payload) != checksumVal) {
      throw FormatException("Invalid NKey CRC");
    }

    // Extract seed
    // Seed NKey: Prefix (2 bytes) + Seed (32 bytes) + CRC (2 bytes)
    // Total 36 bytes.
    if (decoded.length != 36) {
      throw FormatException("Invalid NKey Seed length: ${decoded.length}");
    }

    // Verify it is a seed
    // First byte 18<<3 = 144 (0x90). Second byte is Type.
    // We just return the 32 bytes.
    return decoded.sublist(2, 34);
  }

  static int _getPubPrefix(String seedStr) {
    // Prefix byte for public key depends on seed type.
    // S(eed)U(ser) -> U(ser)
    // S(eed)A(ccount) -> A(ccount)
    // S(eed)O(perator) -> O(perator)

    if (seedStr.startsWith('SU')) return 20 << 3; // 160 (User)
    if (seedStr.startsWith('SA')) return 0; // 0 (Account)
    if (seedStr.startsWith('SO')) return 14 << 3; // 112 (Operator)

    // Default or other types (Server, Cluster, etc not usually used for Connect?)
    // Assume User if unknown or throw?
    // Let's default to User for safety or throw?
    if (seedStr.startsWith('S')) return 20 << 3;

    throw FormatException("Unknown NKey Seed type");
  }

  static int _crc16(Uint8List data) {
    var crc = 0;

    for (var byte in data) {
      crc ^= (byte << 8);

      for (var i = 0; i < 8; i++) {
        if ((crc & 0x8000) != 0) {
          crc = (crc << 1) ^ 0x1021;
        } else {
          crc = (crc << 1);
        }
      }

      crc &= 0xFFFF;
    }

    return crc;
  }

  static String? parseDecoratedJWT(String contents) {
    final regex = RegExp(
      r'-----BEGIN NATS USER JWT-----\s+([a-zA-Z0-9\-_]+(?:\.[a-zA-Z0-9\-_]+){2})\s+------END NATS USER JWT------',
      multiLine: true,
    );

    final match = regex.firstMatch(contents);

    return match?.group(1);
  }

  static String? parseDecoratedNKey(String contents) {
    final regex = RegExp(
      r'-----BEGIN (?:NATS )?USER (?:NKEY )?SEED-----\s+([S][A-Z0-9]+)\s+------END (?:NATS )?USER (?:NKEY )?SEED------',
      multiLine: true,
    );

    final match = regex.firstMatch(contents);

    return match?.group(1);
  }
}
