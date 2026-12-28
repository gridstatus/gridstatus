# How to release

1. Run `uv run utils/bump_version.py <old_version> <new_version>` to bump versions in `pyproject.toml`, `gridstatus/version.py`, `gridstatus/tests/test_version.py`, and `CITATION.cff`. It also sets `date-released` in `CITATION.cff` to today, so correct it if the release is published on a later day
2. Run `uv lock` to update `uv.lock` with the new project version
3. In `CHANGELOG.md`, rename the `v.Next` section to the new version and the date of the release, and check that it covers the changes made since the previous release
4. Create a PR with changes. After merging:
5. Make release on GitHub and tag it with a matching version number. The tag must start with `v` and be followed by the version number. For example, `v0.1.0`
   - The `release.yaml` workflow will publish the package to PyPI after the release has been published.
6. Confirm package was uploaded to [PyPI](https://pypi.org/project/gridstatus/)
