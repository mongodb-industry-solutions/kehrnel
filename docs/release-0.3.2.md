# Kehrnel 0.3.2

- Omit optional events, histories and entries whose only form values are empty
  quantity placeholders, including null magnitudes with a remaining unit.
- Preserve populated sibling values, numeric zero, explicit event times and
  required OPT constraints for both STRUCTURED and FLAT compositions.
- Report nested RM validation failures with the complete JSON path and a
  specific constraint message instead of an unrelated outer `oneOf` error.
  Error messages do not echo submitted clinical values.

Installing this wheel performs no database migration and changes no strategy
package identity. See [installation instructions](python-distribution.md).
