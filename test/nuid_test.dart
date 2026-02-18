import 'package:nats/src/nuid.dart';
import 'package:test/test.dart';

void main() {
  group('NUID Tests', () {
    test('Global NUID', () {
      var n = Nuid.nextGlobal();
      expect(n.length, 22);
    });

    test('NUID Instance', () {
      var nuid = Nuid();
      var n = nuid.next();
      expect(n.length, 22);
    });

    test('NUID Unique', () {
      var nuid = Nuid();
      var entries = <String>{};
      for (var i = 0; i < 10000; i++) {
        var n = nuid.next();
        expect(entries.contains(n), isFalse);
        entries.add(n);
      }
    });

    test('NUID Sequence', () {
      // This test checks if the sequence part (last 10 chars) changes
      // We can't easily test exact sequentiality without mocking Random,
      // but we can check uniqueness and format.
      var nuid = Nuid();
      var n1 = nuid.next();
      var n2 = nuid.next();

      expect(n1, isNot(n2));
      expect(n1.substring(0, 12),
          n2.substring(0, 12)); // Prefix should be same for a while
    });
  });
}
