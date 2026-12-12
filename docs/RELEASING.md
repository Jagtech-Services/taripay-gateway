# Releasing TariPay Gateway

Releases are automated. Version numbers come from the Conventional Commit messages on
`main`, [Release Please](https://github.com/googleapis/release-please) turns them into a
release pull request, and merging that pull request creates the release and publishes
the container image. The maintainer's job is to review and merge the release pull
request, and to check that the image arrived.

This document describes how that works, what the maintainer does, the repository
settings it depends on, and what can only be tested once the first release pull request
is merged.

## The files involved

| File | What it does |
|------|--------------|
| `.github/workflows/release-please.yml` | Runs Release Please on every push to `main`, and calls the Docker Build workflow when a release has just been created. |
| `.github/workflows/docker-build.yml` | Tests the code, builds the image and smoke-tests it. For a release it also pushes the image to the GitHub Container Registry (GHCR). |
| `release-please-config.json` | Release Please's settings: a Go project at the repository root, tags like `v0.1.0`, a first version of 0.1.0, and the rules for versions before 1.0.0. |
| `.release-please-manifest.json` | The last version released. Release Please updates it in every release pull request. It is empty until the first release. |
| `CHANGELOG.md` | Created by the first release pull request and extended by every later one. |
| `docker/gateway/Dockerfile` | The image. Its `APP_VERSION` build argument sets the version the gateway reports. |

## How a release happens

1. Changes are merged into `main` through pull requests, and every commit that lands on
   `main` must follow Conventional Commits, for example
   `fix(webhook): retry after a timeout`. Release Please reads the commits on `main`,
   not pull request titles, so what counts depends on how the pull request is merged:
   - With "Rebase and merge", the method this repository normally uses, every commit in
     the pull request lands on `main` as it is. Each of those commits needs a
     Conventional Commit message; the pull request's title is not used.
   - With "Squash and merge", the pull request becomes one commit. The repository's
     `squash_merge_commit_title` setting is `COMMIT_OR_PR_TITLE`, so GitHub takes that
     commit's title from the commit itself when the pull request has only one commit,
     and from the pull request's title when it has more. Check the title in GitHub's
     merge dialog before confirming the merge.

   A commit whose message does not follow Conventional Commits is skipped without any
   warning: it does not change the version and does not appear in the changelog.
2. Every push to `main` runs the Release Please workflow. If there are changes worth
   releasing since the last release, it opens a release pull request, titled for example
   `chore(main): release 0.1.0`, or updates the one that is already open. The pull
   request changes only `CHANGELOG.md` and `.release-please-manifest.json`, and its
   description shows the version number and the changelog entry for the release.
3. A maintainer reviews and merges the release pull request.
4. That merge is a push to `main`, so the Release Please workflow runs again. This time
   it finds the merged release pull request, creates the tag (for example `v0.1.0`) on
   the merge commit, and publishes a GitHub release whose notes are the changelog entry.
   It then labels the pull request `autorelease: tagged`.
5. In the same workflow run, the `publish-image` job calls the Docker Build workflow
   with the new tag. That workflow:
   - checks out the tag and runs the same build, vet, format, lint and test checks as
     CI;
   - builds the image with `APP_VERSION` set to the version number (`0.1.0` for tag
     `v0.1.0`);
   - runs `gateway -version` in the image and fails if it does not print that version;
   - pushes the image to `ghcr.io/jagtech-services/taripay-gateway`.
6. The merge commit is also built and tested by the CI and Docker Build workflows like
   any other push to `main`. Those runs never push an image.

Every pull request and every push to `main` builds the image and smoke-tests it in the
same way, with the short commit SHA (for example `29c75b7`) as the version, but only a
release pushes an image.

### Image tags

For a release `vX.Y.Z` the image is pushed as:

- `X.Y.Z`, always;
- `X.Y` and `latest`, but only when the release is the repository's latest full
  release.

So publishing an older release's image again, or a pre-release, never moves `X.Y` or
`latest` back to older code. A pre-release such as `v0.2.0-rc.1` only gets its own tag,
`0.2.0-rc.1`. There is no tag with the major version alone, because before 1.0.0 a new
minor version may contain breaking changes.

Merchants who want to upgrade deliberately should run a specific version, such as
`ghcr.io/jagtech-services/taripay-gateway:0.1.0`, rather than `latest`.

The deployment guide, [docs/DEPLOYMENT.md](DEPLOYMENT.md), and its example
`docker/compose.example.yml` do not use a published image yet. They were written before
there was one, so they build the image from a checkout of the repository and upgrade by
pulling a newer commit. Once the first release's image can be pulled, change both to run
a specific version, and change the guide's upgrade steps to match.

## How the version number is chosen

Release Please reads the commits since the last release. Commits that do not follow
Conventional Commits are ignored.

| Commits since the last release | Before 1.0.0 | From 1.0.0 |
|--------------------------------|--------------|------------|
| Only `fix:`, `perf:` or `revert:` | Patch: 0.1.0 to 0.1.1 | Patch: 1.2.3 to 1.2.4 |
| At least one `feat:` | Minor: 0.1.0 to 0.2.0 | Minor: 1.2.3 to 1.3.0 |
| At least one breaking change (`!` after the type, or a `BREAKING CHANGE:` footer) | Minor: 0.1.0 to 0.2.0 | Major: 1.2.3 to 2.0.0 |
| Only `docs:`, `test:`, `refactor:`, `build:`, `ci:`, `chore:` or `style:` | No release | No release |

The first release is 0.1.0 and covers the whole history of the repository.

Before 1.0.0 a breaking change bumps the minor version, as Semantic Versioning allows for
initial development (`bump-minor-pre-major` in `release-please-config.json`). A new
feature also bumps the minor version, so 0.1.0 to 0.2.0 does not by itself say whether
anything broke; the changelog's "Breaking Changes" section does. Setting
`bump-patch-for-minor-pre-major` to `true` would make features bump only the patch
version before 1.0.0, if the project prefers that.

To choose a version by hand, for example to release 1.0.0, merge a commit whose message
has a `Release-As:` footer:

```text
chore: release 1.0.0

Release-As: 1.0.0
```

## What the maintainer does

1. **Review the release pull request.** Check that the version number is the one you
   expect and that the changelog reads well. Do not push changes to the release pull
   request's branch: Release Please rewrites it whenever `main` changes, and your
   changes would be lost.

   To change how a merged pull request appears in the changelog, edit that pull
   request's description (not the release pull request's) and add a block like the one
   below. Release Please uses it instead of the commit message the next time it runs.

   ```text
   BEGIN_COMMIT_OVERRIDE
   fix(webhook): retry a delivery after a timeout
   END_COMMIT_OVERRIDE
   ```

   Use this only on a pull request that was merged with "Squash and merge", which left
   a single commit on `main`. Release Please applies the override to every commit that
   belongs to the pull request, so on a pull request merged with "Rebase and merge" it
   replaces each of its commits with the same entry, and that entry appears in the
   changelog once per commit. The commits of a rebase-merged pull request cannot be
   reworded once they are on `main`, so correct their changelog entries by editing
   `CHANGELOG.md` in an ordinary pull request after the release, and edit the GitHub
   release's notes to match.

2. **Approve and merge it.** `main` requires one approving review and a linear history,
   so merge with "Squash and merge" or "Rebase and merge". The pull request is opened
   by `github-actions[bot]`, so any maintainer can approve it.

3. **Watch the Release Please workflow run** that the merge starts, on the Actions tab.
   The `release-please` job creates the tag and the GitHub release; the `publish-image`
   job runs the tests again and publishes the image. The run's summary lists the image's
   tags and digest.

4. **Check the image.** Once the run has finished:

   ```sh
   docker pull ghcr.io/jagtech-services/taripay-gateway:0.1.0
   docker run --rm ghcr.io/jagtech-services/taripay-gateway:0.1.0 -version
   ```

   The second command should print the version, `0.1.0` in this example.

Wait until a release's image has been published before merging the next release pull
request. Each release decides whether to move `X.Y` and `latest` when it starts
publishing, so two releases published at the same moment could leave `latest` on the
older one.

### When publishing fails

The GitHub release and its tag exist as soon as the `release-please` job succeeds, even
if publishing the image fails afterwards. Publishing also stops, before anything is
pushed, if GitHub's API fails while the job checks the release and works out whether it
is the latest one; in that case nothing needs fixing, so just publish again. Otherwise
fix the cause (often a package permission, see below), then publish the image in one of
two ways:

- On the failed Release Please run, choose "Re-run failed jobs". This repeats
  `publish-image` for the same tag. GitHub only allows re-runs for 30 days.
- On the Actions tab, open the Docker Build workflow, choose "Run workflow", keep the
  branch at `main` and enter the release's tag, for example `v0.1.0`. The workflow only
  accepts the tag of a published GitHub release, and it runs the tests before it builds
  anything.

Do not create a new release to work around a failed publish.

## Repository and organisation settings

The workflows ask for the permissions they need in the workflow files, so the
repository's default `GITHUB_TOKEN` permission can stay at "Read repository contents and
packages permissions". These settings still have to be right:

### GitHub Actions may create pull requests

Release Please opens its pull request with the workflow's `GITHUB_TOKEN`, which GitHub
only allows when "Allow GitHub Actions to create and approve pull requests" is ticked
under the repository's **Settings > Actions > General > Workflow permissions**. When this
document was written, that option was off for this repository. Until it is turned on,
the Release Please workflow fails with an error saying GitHub Actions is not permitted to
create pull requests, and no release pull request appears. If the option cannot be
ticked, it is disabled for the whole organisation, and an organisation owner has to allow
it in the organisation's settings first.

The same option also lets workflows approve pull requests. Someone with write access
could then add a workflow to their own branch that approves their pull request, which
would satisfy the one-review rule on `main`. If that matters more than convenience, leave
the option off and give Release Please a GitHub App token instead (see the next section);
an App's token does not depend on this option.

### Checks on the release pull request

GitHub does not start workflow runs for events caused by `GITHUB_TOKEN`. The release pull
request is opened with that token, so CI and Docker Build do not run on it. Today this
does not block merging, because `main` does not require status checks, and the pull
request only changes `CHANGELOG.md` and the manifest. The merge commit is tested on
`main`, and the tagged commit is tested again before its image is published.

If required status checks are added to `main` later, the release pull request will wait
for checks that never start. Either close and reopen the pull request, which starts the
checks because a person did it, or give Release Please a token of its own instead of
`GITHUB_TOKEN`: preferably an installation token from a GitHub App owned by the
organisation, passed to the action's `token` input, or a fine-grained personal access
token stored as a repository secret. Events caused by such a token do start workflows,
so CI would run on the release pull request, and the tag could then also start other
workflows. That is a change to `release-please.yml` and a decision for the project
owner, because it means creating and looking after a credential.

The same rule is why the image is not published by a workflow that waits for a `v*` tag
to be pushed: a tag created with `GITHUB_TOKEN` would never start it. The Release Please
workflow calls the Docker Build workflow directly instead.

### The container package

The first published release creates the container package `taripay-gateway` under the
Jagtech-Services organisation, at `ghcr.io/jagtech-services/taripay-gateway`. After that
first publish, open the package (the organisation's **Packages** tab) and check three
things:

- **Visibility.** Merchants can only pull the image without logging in if the package is
  public. The organisation's other container packages are private, so expect this one to
  start private too. Change it under the package's **Package settings > Danger Zone >
  Change visibility**. GitHub does not let a public package be made private again, so
  this is a one-way decision for the project owner. The organisation's
  **Settings > Packages** must allow public packages to be created for the option to be
  available.
- **Link to the repository.** The image carries the label
  `org.opencontainers.image.source` with this repository's URL, which is how GitHub
  connects a container package to a repository. The package page should show
  "Jagtech-Services/taripay-gateway". If it does not, use **Connect repository** on the
  package page.
- **Actions access.** Under **Package settings > Manage Actions access**, this repository
  must have the Write or Admin role, or later releases cannot push to the package.
  GitHub normally gives that role to the repository whose workflow created the package,
  but check it.

If a package with the same name already exists in the organisation and was created some
other way, the first push fails with a "permission denied" error until this repository is
given Write access to it under **Manage Actions access**.

## What cannot be tested before the first release

Some of this can only be exercised for real on `main`, and some only when a release is
created.

Tested on every pull request and every push to `main`:

- the workflow files themselves, which the CI workflow checks with
  [actionlint](https://github.com/rhysd/actionlint), including the shell scripts in
  them;
- the build, vet, format, lint and test checks;
- that the Dockerfile's Go version matches `go.mod`;
- that the image builds, starts, and reports the version it was built with.

Only after this setup is merged into `main`:

- the Release Please workflow runs for the first time, and it can only open the first
  release pull request once GitHub Actions is allowed to create pull requests (see above).

Only when the first release pull request is merged:

- creating the tag and the GitHub release;
- the handoff from the Release Please workflow to the Docker Build workflow, with the
  release's tag;
- logging in to GHCR, creating the package and pushing to it with `GITHUB_TOKEN`;
- the image tags, labels and the package's link to the repository.

Watch that first release's workflow run closely and use the steps in "When publishing
fails" if the image is not published.

### Optional: rehearse the publish step

The GHCR part can be tried before the first real release, once this setup is on `main`:

1. Create a pre-release by hand: on the repository's **Releases** page choose "Draft a
   new release", create the tag `v0.0.0-rc.1` on `main`, tick "Set as a pre-release" and
   publish it.
2. Run the Docker Build workflow by hand with `v0.0.0-rc.1` as the tag. It publishes
   `ghcr.io/jagtech-services/taripay-gateway:0.0.0-rc.1` and, being a pre-release, leaves
   `latest` alone.
3. Check the package's visibility, link and Actions access as described above.
4. Delete the pre-release and its tag, and delete the `0.0.0-rc.1` version from the
   package.

This proves that the registry login, the package permissions and the push work. It does
not test the handoff from Release Please, which only a real release can.
