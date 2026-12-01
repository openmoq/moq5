# Third-party material

## tests/vectors/

- **Source**: https://github.com/Eyevinn/locmaf, tag `v0.2.1`, commit
  `47debae8b0cf802fdbeec470830ba11c325dda9b`, directory `testdata/vectors/`
- **License**: MIT, "Copyright (c) 2026 Eyevinn Technology AB"; the licence
  text is kept beside the files as `tests/vectors/LICENSE`.
- **Content**: the reference implementation's golden vectors for LOCMAF
  packaging version "0.3": 14 cases, each a CMAF Header (`init.mp4`), its
  LOCMAF Objects, the canonical CMAF chunk and the effective values of each
  Object, and a manifest giving the SHA-256 of every file. Copied unmodified.
- **Usage**: test data only, read by the `locmaf_vectors` test
  (`tests/test_locmaf_vectors.c`). Nothing here is compiled into a library or
  installed.
