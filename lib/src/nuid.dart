import 'dart:math';
import 'dart:typed_data';

/// NUID needs to be very fast to generate and truly unique, all while being entropy pool friendly.
/// We will use 12 bytes of crypto random data (micros at time of creation)
/// and 10 bytes of sequential data with a large increment.
/// Total is 22 bytes of base 62 ascii text.
class Nuid {
  static const _digits =
      '0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz';
  static const _base = 62;
  static const _preLen = 12;
  static const _seqLen = 10;
  static const _totalLen = _preLen + _seqLen;
  static const _maxSeq = 839299365868340224; // base^seqLen

  final Random _rng = Random.secure();
  final _pre = Uint8List(_preLen);
  int _seq = 0;
  int _inc = 0;

  static final Nuid _instance = Nuid();

  Nuid() {
    _randomizePrefix();
    _resetSequential();
  }

  /// Returns a new globally unique identifier.
  String next() {
    _seq += _inc;
    if (_seq >= _maxSeq) {
      _randomizePrefix();
      _resetSequential();
    }

    // Copy prefix
    final b = Uint8List(_totalLen);
    for (var i = 0; i < _preLen; i++) {
      b[i] = _pre[i];
    }

    // Append sequence
    var l = _seq;
    for (var i = _totalLen - 1; i >= _preLen; i--) {
      b[i] = _digits.codeUnitAt(l % _base);
      l ~/= _base;
    }

    return String.fromCharCodes(b);
  }

  void _randomizePrefix() {
    for (var i = 0; i < _preLen; i++) {
      _pre[i] = _digits.codeUnitAt(_rng.nextInt(_base));
    }
  }

  void _resetSequential() {
    // Random.nextInt limit is 2^32. We construct a larger random number for _seq.
    const maxRand32 = 0x100000000; // 2^32, avoid shift overflow in JS.
    _seq = _rng.nextInt(maxRand32) + (_rng.nextInt(maxRand32) * maxRand32);
    if (_seq < 0) _seq = _seq.abs();
    _seq = _seq % _maxSeq;
    _inc = _rng.nextInt(800) + 33; // min inc 33
  }

  /// Global instance helper
  static String nextGlobal() => _instance.next();
}
