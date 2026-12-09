# Changelog

## [Unreleased]
- Fix `process_files` finding nothing when given the path to a single
  recording (a zip, or an unzipped folder with io.json)
- Declare the packages psidata imports (jmespath, joblib, matplotlib,
  psiaudio, scipy, tqdm), which a fresh install was missing
- Run the tests on GitHub, and publish to PyPI only if they pass
- Add `--include PATTERN` to the summary commands (and `include` to
  `process_files`) to process only recordings whose name matches, e.g.,
  `"*freefield*"` or `"*G020-1*"`

## [0.1.5]
- Implement support for reading Bcolz data without bcolz installed

## [0.1.4]
- Fix initialization of BcolzSignal

## [0.1.3]
- Fix import of BcolzSignal
