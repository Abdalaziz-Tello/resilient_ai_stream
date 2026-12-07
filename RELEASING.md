# Releasing

Every version published to pub.dev gets, in the same step, a git tag
`vX.Y.Z` on the exact commit that was published and a GitHub Release with
hand-written notes. For most readers the release page is the only page they
will ever read, so it is part of the release, not an afterthought.

## Checklist

1. **Green CI on the commit you will publish.** The full workflow, including
   the bad-network harness at 1,000 seeds and the real-socket tier.
2. **Version and CHANGELOG.** Set `version:` in `pubspec.yaml`, and turn the
   `## Unreleased` heading into `## X.Y.Z`. If anything that used to work now
   fails, add a "Migrating from" note at the top that says what breaks and
   what to do about it.
3. **Docs match the code.** README results table, `doc/metrics.md`,
   `doc/limitations.md`: every claim must still be what CI proves.
4. **Dry run.** `dart pub publish --dry-run` must show 0 warnings, and must
   not list `tool/`, the WHATWG draft or any `.env` file.
5. **Commit, push, merge to `main`.** The commit you will tag is the commit
   you publish.
6. **Publish and tag together.** Use one of the two:
   - **Tag-driven (preferred, if automated publishing is enabled on pub.dev):**
     `git tag -a vX.Y.Z -m "X.Y.Z" && git push origin vX.Y.Z`. The publish
     workflow checks pub.dev first. It publishes only a version that is not
     there yet; for an existing version it skips and succeeds.
   - **Manual:** `dart pub publish` from the clean commit, then tag that same
     commit as above. The tag push runs the workflow, which sees the version
     on pub.dev and skips.
7. **Confirm the tag points at the published commit.** Download the archive
   from `https://pub.dev/api/archives/resilient_ai_stream-X.Y.Z.tar.gz` and
   compare it with `git archive vX.Y.Z`, or at least check that the tagged
   `pubspec.yaml` says X.Y.Z.
8. **GitHub Release, written by hand.** Create it from tag `vX.Y.Z` with the
   title `X.Y.Z`. Do not use generated notes. Keep the notes in
   `tool/release/notes/vX.Y.Z.md`, and structure them like this:
   - **First:** what the release fixes or adds, in plain words, for someone
     deciding whether to upgrade.
   - **Then:** the migration notes, if anything now fails that used to work.
   - **Then:** the evidence, with links to the README results table and
     `doc/limitations.md`, and the limits stated as plainly as in the README.
   - **Then:** links to the CHANGELOG entry and the pub.dev page.
9. **Check both pages.** The version on pub.dev, and the release on GitHub.

## Why the publish workflow checks pub.dev first

`.github/workflows/publish.yml` runs on every `v*` tag. Its first job runs
`tool/release/check_unpublished.sh`, which:

- fails if the tag is not `v` + the `pubspec.yaml` version;
- skips the publish, successfully, if that version is already on pub.dev;
- publishes only when pub.dev answers that the version does not exist;
- fails on any other answer, rather than guessing.

That makes tagging an already-published version, and re-running the
workflow, harmless.

GitHub runs the workflow file *as it exists in the tagged commit*. A tag on a
commit older than this check runs the old workflow. That old workflow tries
to publish, and pub.dev rejects it because the version already exists. Nothing
is published, but that run shows as failed.
