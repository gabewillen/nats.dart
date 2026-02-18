import 'types.dart';

bool _containsWhitespace(String s) {
  for (var i = 0; i < s.length; i++) {
    var c = s.codeUnitAt(i);
    if (c == 32 || c == 9 || c == 10 || c == 13) {
      return true;
    }
  }
  return false;
}

void validateSubject(String subject) {
  if (subject.isEmpty) {
    throw errBadSubject;
  }
  if (_containsWhitespace(subject)) {
    throw errBadSubject;
  }
}

bool badSubject(String subject) {
  if (subject.isEmpty) {
    return true;
  }
  if (_containsWhitespace(subject)) {
    return true;
  }
  var tokens = subject.split('.');
  for (var t in tokens) {
    if (t.isEmpty) {
      return true;
    }
  }
  return false;
}

bool badQueue(String queue) {
  if (queue.isEmpty) {
    return true;
  }
  return _containsWhitespace(queue);
}
