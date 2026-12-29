# Kehrnel 0.3.3

- Normalize empty optional form values consistently across the 15 native
  simplified datatypes, including an empty generic `|value` count placeholder.
- Preserve numeric zero, false, populated siblings and required OPT constraints.
  Unknown leaf attributes and partially populated values remain errors.
- Add a packaged empty-input matrix for STRUCTURED and FLAT, HTTP persistence
  regression cases, and atomic rejection checks for required values.
- Document the published openEHR Simplified Formats specification separately from
  Kehrnel's empty-form compatibility policy and remaining profile limitations.

No database migration or strategy package identity change is required.
