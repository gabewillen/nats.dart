import 'dart:typed_data';
import 'dart:convert';

// States
const int OP_START = 0;
const int OP_PLUS = 1;
const int OP_PLUS_O = 2;
const int OP_PLUS_OK = 3;
const int OP_MINUS = 4;
const int OP_MINUS_E = 5;
const int OP_MINUS_ER = 6;
const int OP_MINUS_ERR = 7;
const int OP_MINUS_ERR_SPC = 8;
const int MINUS_ERR_ARG = 9;
const int OP_M = 10;
const int OP_MS = 11;
const int OP_MSG = 12;
const int OP_MSG_SPC = 13;
const int MSG_ARG = 14;
const int MSG_PAYLOAD = 15;
const int MSG_END = 16;
const int OP_H = 17;
const int OP_P = 18;
const int OP_PI = 19;
const int OP_PIN = 20;
const int OP_PING = 21;
const int OP_PO = 22;
const int OP_PON = 23;
const int OP_PONG = 24;
const int OP_I = 25;
const int OP_IN = 26;
const int OP_INF = 27;
const int OP_INFO = 28;
const int OP_INFO_SPC = 29;
const int INFO_ARG = 30;

class MsgArg {
  Uint8List? subject;
  Uint8List? reply;
  int sid = 0;
  int size = 0;
  int hdr = -1;

  void clear() {
    subject = null;
    reply = null;
    sid = 0;
    size = 0;
    hdr = -1;
  }
}

abstract class ParserListener {
  void onMessage(MsgArg arg, Uint8List data);
  void onOK();
  void onError(String error);
  void onPing();
  void onPong();
  void onInfo(Map<String, dynamic> info);
}

class Parser {
  final ParserListener _listener;

  int _state = OP_START;
  int _as = 0; // arg start index
  int _drop = 0;
  int _hdr = -1;
  final MsgArg _ma = MsgArg();

  Uint8List? _argBuf;
  Uint8List? _msgBuf;

  // Scratch buffer for split args

  Parser(this._listener);

  void parse(Uint8List buf) {
    int i = 0;
    int len = buf.length;
    _as = 0; // Reset arg start index for new buffer

    // We allow i to be manipulated within the loop
    while (i < len) {
      int b = buf[i];

      switch (_state) {
        case OP_START:
          switch (b) {
            case 77: // 'M'
            case 109: // 'm'
              _state = OP_M;
              _hdr = -1;
              _ma.hdr = -1;
              break;
            case 72: // 'H'
            case 104: // 'h'
              _state = OP_H;
              _hdr = 0;
              _ma.hdr = 0;
              break;
            case 80: // 'P'
            case 112: // 'p'
              _state = OP_P;
              break;
            case 43: // '+'
              _state = OP_PLUS;
              break;
            case 45: // '-'
              _state = OP_MINUS;
              break;
            case 73: // 'I'
            case 105: // 'i'
              _state = OP_I;
              break;
            default:
              throw FormatException(
                  "nats: Parse Error [{_state}]: '${String.fromCharCode(b)}'");
          }
          break;

        case OP_H:
          switch (b) {
            case 77: // 'M'
            case 109: // 'm'
              _state = OP_M;
              break;
            default:
              throw FormatException(
                  "nats: Parse Error [{_state}]: '${String.fromCharCode(b)}'");
          }
          break;

        case OP_M:
          switch (b) {
            case 83: // 'S'
            case 115: // 's'
              _state = OP_MS;
              break;
            default:
              throw FormatException(
                  "nats: Parse Error [{_state}]: '${String.fromCharCode(b)}'");
          }
          break;

        case OP_MS:
          switch (b) {
            case 71: // 'G'
            case 103: // 'g'
              _state = OP_MSG;
              break;
            default:
              throw FormatException(
                  "nats: Parse Error [{_state}]: '${String.fromCharCode(b)}'");
          }
          break;

        case OP_MSG:
          switch (b) {
            case 32: // ' '
            case 9: // '\t'
              _state = OP_MSG_SPC;
              break;
            default:
              throw FormatException(
                  "nats: Parse Error [{_state}]: '${String.fromCharCode(b)}'");
          }
          break;

        case OP_MSG_SPC:
          switch (b) {
            case 32: // ' '
            case 9: // '\t'
              break; // continue
            default:
              _state = MSG_ARG;
              _as = i; // mark start of args
          }
          break;

        case MSG_ARG:
          switch (b) {
            case 13: // '\r'
              _drop = 1;
              break;
            case 10: // '\n'
              Uint8List arg;
              if (_argBuf != null) {
                // Combine with existing arg buffer
                var bb = BytesBuilder();
                bb.add(_argBuf!);
                bb.add(buf.sublist(_as, i - _drop));
                arg = bb.toBytes();
                _argBuf = null;
              } else {
                arg = buf.sublist(_as, i - _drop);
              }
              _processMsgArgs(arg);
              _drop = 0;
              _as = i + 1;
              _state = MSG_PAYLOAD;

              // Jump ahead to end of payload if possible
              // i is currently at '\n', so payload starts at i+1
              // We want to skip the loop logic for the payload bytes
              // equivalent to: i = _as + _ma.size - 1;
              // (minus 1 because loop increments i)
              i = _as + _ma.size - 1;
              break;

            default:
              if (_argBuf != null) {
                // We are in split arg mode, appending to builder is handled at end of buffer check
                // but nats.go appends byte by byte here?
                // nats.go: if nc.ps.argBuf != nil { nc.ps.argBuf = append(nc.ps.argBuf, b) }
                // We prefer to slice at end for performance.
              }
          }
          break;

        case MSG_PAYLOAD:
          if (_msgBuf != null) {
            // Continuing a split payload
            if (_msgBuf!.length >= _ma.size) {
              _listener.onMessage(_ma, _msgBuf!);
              _msgBuf = null;
              _argBuf = null; // Clear argBuf if it was used for cloning
              _state = MSG_END;
              _as = i; // Reset as? No, MSG_END expects \n
              // i should point to the char BEFORE MSG_END processing
              // but we are in the loop.
              // Actually if we completed payload, we should transition to MSG_END.
              // But we haven't consumed this byte 'b' yet in this logic flow?
              // Wait, if _msgBuf is full, we shouldn't be in this switch case for 'b',
              // we should have transitioned earlier.
              // Re-aligning with nats.go logic:
              // nats.go handles MSG_PAYLOAD by copying chunks, not byte-by-byte switch.
            } else {
              // Copy logic
              int toCopy = _ma.size - _msgBuf!.length;
              int avail = len - i;
              if (avail < toCopy) {
                toCopy = avail;
              }
              if (toCopy > 0) {
                var bb = BytesBuilder();
                bb.add(_msgBuf!);
                bb.add(buf.sublist(i, i + toCopy));
                _msgBuf = bb.toBytes();
                i = (i + toCopy) - 1;
              } else {
                // append single byte?
                var bb = BytesBuilder();
                bb.add(_msgBuf!);
                bb.addByte(b);
                _msgBuf = bb.toBytes();
              }

              if (_msgBuf!.length >= _ma.size) {
                _listener.onMessage(_ma, _msgBuf!);
                _msgBuf = null;
                _argBuf = null;
                _state = MSG_END;
              }
            }
          } else if (i - _as >= _ma.size) {
            // We have full payload in current buffer
            _listener.onMessage(_ma, buf.sublist(_as, i));
            _state = MSG_END;
            _argBuf = null;
            _msgBuf = null;
            // We just consumed the payload up to i (exclusive).
            // Current b is at i.
            // nats.go: i is index.
            // if i-as >= size, we process buf[as:i].
            // state = MSG_END.
            // We need to re-process b in MSG_END state?
            // nats.go falls through loop? No, it sets state and continues loop.
            // So b (at i) will be processed by MSG_END in *next* iteration?
            // No, nats.go loop: checks state, switch(state).
            // If we change state inside switch, we need to ensure we don't skip processing if needed.
            // But here, we arrived at i such that the distance covers payload.
            // So b is actually the first byte AFTER payload (likely '\r' or '\n').
            // So we should re-evaluate b with MSG_END state.
            // Dart switch doesn't fall through to other cases with changed state easily without label/re-loop.
            // We can decrement i and break to let loop increment and process b with new state?
            i--;
          }
          break;

        case MSG_END:
          switch (b) {
            case 10: // '\n'
              _drop = 0;
              _as = i + 1;
              _state = OP_START;
              break;
            default:
            // continue
          }
          break;

        case OP_PLUS:
          switch (b) {
            case 79: // 'O'
            case 111: // 'o'
              _state = OP_PLUS_O;
              break;
            default:
              throw FormatException(
                  "nats: Parse Error [{_state}]: '${String.fromCharCode(b)}'");
          }
          break;
        case OP_PLUS_O:
          switch (b) {
            case 75: // 'K'
            case 107: // 'k'
              _state = OP_PLUS_OK;
              break;
            default:
              throw FormatException(
                  "nats: Parse Error [{_state}]: '${String.fromCharCode(b)}'");
          }
          break;
        case OP_PLUS_OK:
          switch (b) {
            case 10: // '\n'
              _listener.onOK();
              _drop = 0;
              _state = OP_START;
              break;
          }
          break;

        case OP_MINUS:
          switch (b) {
            case 69: // 'E'
            case 101: // 'e'
              _state = OP_MINUS_E;
              break;
            default:
              throw FormatException(
                  "nats: Parse Error [{_state}]: '${String.fromCharCode(b)}'");
          }
          break;
        case OP_MINUS_E:
          switch (b) {
            case 82: // 'R'
            case 114: // 'r'
              _state = OP_MINUS_ER;
              break;
            default:
              throw FormatException(
                  "nats: Parse Error [{_state}]: '${String.fromCharCode(b)}'");
          }
          break;
        case OP_MINUS_ER:
          switch (b) {
            case 82: // 'R'
            case 114: // 'r'
              _state = OP_MINUS_ERR;
              break;
            default:
              throw FormatException(
                  "nats: Parse Error [{_state}]: '${String.fromCharCode(b)}'");
          }
          break;
        case OP_MINUS_ERR:
          switch (b) {
            case 32: // ' '
            case 9: // '\t'
              _state = OP_MINUS_ERR_SPC;
              break;
            default:
              throw FormatException(
                  "nats: Parse Error [{_state}]: '${String.fromCharCode(b)}'");
          }
          break;
        case OP_MINUS_ERR_SPC:
          switch (b) {
            case 32: // ' '
            case 9: // '\t'
              break;
            default:
              _state = MINUS_ERR_ARG;
              _as = i;
          }
          break;
        case MINUS_ERR_ARG:
          switch (b) {
            case 13: // '\r'
              _drop = 1;
              break;
            case 10: // '\n'
              Uint8List arg;
              if (_argBuf != null) {
                var bb = BytesBuilder();
                bb.add(_argBuf!);
                bb.add(buf.sublist(_as, i - _drop));
                arg = bb.toBytes();
                _argBuf = null;
              } else {
                arg = buf.sublist(_as, i - _drop);
              }
              _listener.onError(utf8.decode(arg));
              _drop = 0;
              _as = i + 1;
              _state = OP_START;
              break;
            default:
              if (_argBuf != null) {
                // handled at end
              }
          }
          break;

        case OP_P:
          switch (b) {
            case 73: // 'I'
            case 105: // 'i'
              _state = OP_PI;
              break;
            case 79: // 'O'
            case 111: // 'o'
              _state = OP_PO;
              break;
            default:
              throw FormatException(
                  "nats: Parse Error [{_state}]: '${String.fromCharCode(b)}'");
          }
          break;
        case OP_PI:
          switch (b) {
            case 78: // 'N'
            case 110: // 'n'
              _state = OP_PIN;
              break;
            default:
              throw FormatException(
                  "nats: Parse Error [{_state}]: '${String.fromCharCode(b)}'");
          }
          break;
        case OP_PIN:
          switch (b) {
            case 71: // 'G'
            case 103: // 'g'
              _state = OP_PING;
              break;
            default:
              throw FormatException(
                  "nats: Parse Error [{_state}]: '${String.fromCharCode(b)}'");
          }
          break;
        case OP_PING:
          if (b == 10) {
            _listener.onPing();
            _drop = 0;
            _state = OP_START;
          }
          break;

        case OP_PO:
          switch (b) {
            case 78: // 'N'
            case 110: // 'n'
              _state = OP_PON;
              break;
            default:
              throw FormatException(
                  "nats: Parse Error [{_state}]: '${String.fromCharCode(b)}'");
          }
          break;
        case OP_PON:
          switch (b) {
            case 71: // 'G'
            case 103: // 'g'
              _state = OP_PONG;
              break;
            default:
              throw FormatException(
                  "nats: Parse Error [{_state}]: '${String.fromCharCode(b)}'");
          }
          break;
        case OP_PONG:
          if (b == 10) {
            _listener.onPong();
            _drop = 0;
            _state = OP_START;
          }
          break;

        case OP_I:
          switch (b) {
            case 78: // 'N'
            case 110: // 'n'
              _state = OP_IN;
              break;
            default:
              throw FormatException(
                  "nats: Parse Error [{_state}]: '${String.fromCharCode(b)}'");
          }
          break;
        case OP_IN:
          switch (b) {
            case 70: // 'F'
            case 102: // 'f'
              _state = OP_INF;
              break;
            default:
              throw FormatException(
                  "nats: Parse Error [{_state}]: '${String.fromCharCode(b)}'");
          }
          break;
        case OP_INF:
          switch (b) {
            case 79: // 'O'
            case 111: // 'o'
              _state = OP_INFO;
              break;
            default:
              throw FormatException(
                  "nats: Parse Error [{_state}]: '${String.fromCharCode(b)}'");
          }
          break;
        case OP_INFO:
          switch (b) {
            case 32: // ' '
            case 9: // '\t'
              _state = OP_INFO_SPC;
              break;
            default:
              throw FormatException(
                  "nats: Parse Error [{_state}]: '${String.fromCharCode(b)}'");
          }
          break;
        case OP_INFO_SPC:
          switch (b) {
            case 32: // ' '
            case 9: // '\t'
              break;
            default:
              _state = INFO_ARG;
              _as = i;
          }
          break;
        case INFO_ARG:
          switch (b) {
            case 13: // '\r'
              _drop = 1;
              break;
            case 10: // '\n'
              Uint8List arg;
              if (_argBuf != null) {
                var bb = BytesBuilder();
                bb.add(_argBuf!);
                bb.add(buf.sublist(_as, i - _drop));
                arg = bb.toBytes();
                _argBuf = null;
              } else {
                arg = buf.sublist(_as, i - _drop);
              }
              _processInfo(arg);
              _drop = 0;
              _as = i + 1;
              _state = OP_START;
              break;
            default:
              if (_argBuf != null) {
                // handled at end
              }
          }
          break;

        default:
          throw FormatException(
              "nats: Parse Error [{_state}]: '${String.fromCharCode(b)}'");
      }

      i++;
    }

    // Check for split buffer scenarios
    if ((_state == MSG_ARG || _state == MINUS_ERR_ARG || _state == INFO_ARG)) {
      if (_argBuf == null) {
        _argBuf = buf.sublist(_as, i - _drop);
      } else {
        // Append to existing
        var bb = BytesBuilder();
        bb.add(_argBuf!);
        bb.add(buf.sublist(_as, i - _drop));
        _argBuf = bb.toBytes();
      }
    }

    // Check for split msg
    if (_state == MSG_PAYLOAD && _msgBuf == null) {
      // If we reached here, it means we are in MSG_PAYLOAD but ran out of buffer
      // We need to capture the split
      // But wait, if we are in MSG_PAYLOAD state, we might have transitioned there
      // in this call (from MSG_ARG).
      // If we did, i is at payload start.
      // If we are continuing, i is 0.
      // Wait, the switch(MSG_PAYLOAD) logic above attempts to consume.
      // If it consumed partial, it sets _msgBuf and i=len.
      // So we might not need extra logic here IF the switch logic covers it.
      // My switch logic for MSG_PAYLOAD:
      // if avail < toCopy -> create _msgBuf, i = (i+toCopy) - 1.
      // If toCopy is larger than avail, i will be > len-1?
      // No.
      // If avail < toCopy:
      // toCopy = avail.
      // i = (i + avail) - 1.
      // i becomes len - 1.
      // Loop increments i -> len. Loop terminates.
      // So _msgBuf is set correctly inside switch.

      // HOWEVER, there is a case:
      // Transition from MSG_ARG to MSG_PAYLOAD.
      // i is set to _as + _ma.size - 1.
      // If this index is >= len, we have a split payload.
      // We need to capture what we have.

      if (i >= len) {
        // We overshot.
        // The start of payload is at _as (set in MSG_ARG case 10).
        // Actually, in MSG_ARG case 10, we set _as = i + 1.
        // Then we set i = _as + size - 1.
        // So payload starts at _as.
        int payloadStart = _as;
        int availablePayload = len - payloadStart;

        if (availablePayload > 0) {
          _msgBuf = buf.sublist(payloadStart);
        } else {
          _msgBuf = Uint8List(0);
        }

        // Check if we need to clone MsgArg because it might point to _argBuf which is reused?
        // In Dart, sublist creates a copy? Yes.
        // MsgArg fields (subject, reply) are Uint8Lists.
        // If they were created via sublist from 'buf', they are safe unless 'buf' is reused mutable buffer (rare in Dart, usually new list).
        // But if we used _argBuf (scratch), we might need to be careful?
        // My logic creates new Uint8List from BytesBuilder or sublist.
        // So they should be independent.

        // However, we need to ensure we don't lose the msgArg state.
        // _ma is a class member, so it persists.
      }
    }
  }

  void _processMsgArgs(Uint8List arg) {
    String s = utf8.decode(arg).trim();
    List<String> parts = s.split(RegExp(r'\s+'));

    // Valid formats:
    // Subject Sid Size
    // Subject Sid Reply Size
    // Subject Sid HeaderSize Size (Header Msg)
    // Subject Sid Reply HeaderSize Size (Header Msg)

    // We need to handle them.
    // For Phase 1, we might not support Headers fully, but let's parse if present.

    if (parts.length == 3) {
      _ma.subject = Uint8List.fromList(utf8.encode(parts[0]));
      _ma.sid = int.parse(parts[1]);
      _ma.reply = null;
      _ma.hdr = -1;
      _ma.size = int.parse(parts[2]);
    } else if (parts.length == 4) {
      // Could be Subject Sid Reply Size OR Subject Sid HdrSize Size
      // How to distinguish?
      // NATS server sends 'HMSG' (OP_H) for headers?
      // No, protocol says:
      // MSG  -> Subject Sid [Reply] Size
      // HMSG -> Subject Sid [Reply] HdrSize Size

      // My parser handles OP_MSG vs OP_H (HMSG).
      // So if _state was OP_MSG (or MSG_ARG derived from it), it is standard MSG.
      // But wait, my parser treats MSG_ARG for both?
      // No, OP_H -> ... -> OP_MSG?
      // In nats.go: OP_H ('H') -> OP_M ('M')... -> OP_MSG.
      // Wait, HMSG logic:
      // 'H', 'M', 'S', 'G'.
      // My parser: OP_H -> OP_M -> OP_MS -> OP_MSG.
      // So both MSG and HMSG end up in OP_MSG state.
      // But nats.go sets `nc.ps.hdr` flag!
      // I added `_hdr` and `_ma.hdr` in my code.

      if (_hdr >= 0) {
        // It is HMSG
        // 4 parts: Subject Sid HdrSize Size
        _ma.subject = Uint8List.fromList(utf8.encode(parts[0]));
        _ma.sid = int.parse(parts[1]);
        _ma.reply = null;
        _ma.hdr = int.parse(parts[2]);
        _ma.size = int.parse(parts[3]);
      } else {
        // MSG
        // 4 parts: Subject Sid Reply Size
        _ma.subject = Uint8List.fromList(utf8.encode(parts[0]));
        _ma.sid = int.parse(parts[1]);
        _ma.reply = Uint8List.fromList(utf8.encode(parts[2]));
        _ma.hdr = -1;
        _ma.size = int.parse(parts[3]);
      }
    } else if (parts.length == 5) {
      // Must be HMSG with Reply
      _ma.subject = Uint8List.fromList(utf8.encode(parts[0]));
      _ma.sid = int.parse(parts[1]);
      _ma.reply = Uint8List.fromList(utf8.encode(parts[2]));
      _ma.hdr = int.parse(parts[3]);
      _ma.size = int.parse(parts[4]);
    } else {
      // Error
      // For now silent fail or print
    }
  }

  void _processInfo(Uint8List arg) {
    try {
      String jsonString = utf8.decode(arg);
      Map<String, dynamic> info = jsonDecode(jsonString);
      _listener.onInfo(info);
    } catch (e) {
      _listener.onError("Invalid INFO JSON: $e");
    }
  }
}
