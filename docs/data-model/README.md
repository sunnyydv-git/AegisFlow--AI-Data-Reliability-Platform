# Data model documentation

- [`data-dictionary.md`](data-dictionary.md) documents all six source schemas,
  physical types, relationships, and the ER diagram from the generator.
- [`source-to-silver-contracts.md`](source-to-silver-contracts.md) records the
  implemented local Silver rules, lineage, types, quarantine semantics, and
  Gold mapping.

The dictionary describes generated source data. The Silver contract describes
the local transformation implementation; Glue Catalog and Athena execution
remain unverified in AWS.

\n
