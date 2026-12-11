"""Publish the GitHub release for Capstan's verified Hex read-back."""

import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import tarfile
from urllib.parse import quote


VERSION = r"[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?(?:\+[0-9A-Za-z.-]+)?"


def require(condition, message):
    if not condition:
        raise ValueError(message)


def git_file(commit, path):
    return subprocess.check_output(["git", "show", f"{commit}:{path}"], text=True)


def release_notes(changelog, version):
    heading = re.compile(r"^ {0,3}##[ \t]+\[" + re.escape(version) + r"\](?:[ \t]|$)")
    lines = []
    fence = None
    for line in changelog.splitlines():
        marker = re.match(r"^ {0,3}(`{3,}|~{3,})(.*)$", line)
        if marker:
            delimiter, tail = marker.groups()
            if fence is None:
                fence = delimiter
            elif delimiter.startswith(fence) and not tail.strip():
                fence = None
        elif fence is None and re.match(r"^ {0,3}#{1,2}(?:[ \t]|$)", line):
            if lines:
                break
            if heading.match(line):
                lines.append(line)
            continue
        if lines:
            lines.append(line)
    require(any(line.strip() for line in lines[1:]), f"CHANGELOG.md lacks notes for {version}")
    return "\n".join(lines).strip() + "\n"


def sha256(path):
    with path.open("rb") as handle:
        return hashlib.file_digest(handle, "sha256").hexdigest()


def verified_release(commit, assets):
    landed = subprocess.run(["git", "merge-base", "--is-ancestor", commit, "HEAD"], check=False)
    require(landed.returncode == 0, "Release commit is outside the dispatched default-branch history")
    versions = re.findall(rf'(?m)^  @version "({VERSION})"$', git_file(commit, "mix.exs"))
    require(len(versions) == 1, "The release commit must declare one Capstan version in mix.exs")
    version, = versions
    tag = f"baselabs_capstan-v{version}"
    package = f"capstan-{version}.tar"
    docs = f"capstan-{version}-docs.tar.gz"
    filenames = {package, docs, "SHA256SUMS"}
    entries = list(assets.iterdir())
    require({entry.name for entry in entries} == filenames
            and all(entry.is_file() and not entry.is_symlink() for entry in entries),
            "Read-back must contain the package archive, docs archive, and SHA256SUMS")
    hashes = {name: sha256(assets / name) for name in (package, docs)}
    checksums = "".join(f"{digest}  {name}\n" for name, digest in hashes.items())
    require((assets / "SHA256SUMS").read_bytes() == checksums.encode("ascii"),
            "Read-back archive checksums differ from SHA256SUMS")

    with tarfile.open(assets / docs, "r:gz") as archive:
        markers = [entry for entry in archive if entry.name == "release.json"]
        require(len(markers) == 1 and markers[0].isfile() and markers[0].size <= 4096,
                "The read-back docs must contain one regular release.json")
        with archive.extractfile(markers[0]) as marker:
            identity = json.load(marker)
    require(identity == {"package": "capstan", "version": version,
                         "commit": commit, "source_ref": tag},
            "The read-back docs identify a different package, version, release commit, or tag")

    hashes["SHA256SUMS"] = sha256(assets / "SHA256SUMS")
    notes = release_notes(git_file(commit, "CHANGELOG.md"), version)
    return version, tag, {name: f"sha256:{digest}" for name, digest in hashes.items()}, notes


def github(endpoint, *, method="GET", data=None, paginate=False, missing=False):
    argv = ["gh", "api", "--method", method]
    if paginate:
        argv.extend(["--paginate", "--slurp"])
    if missing:
        argv.append("--include")
    if data is not None:
        argv.extend(["--input", "-"])
    result = subprocess.run(
        [*argv, endpoint], input=json.dumps(data) if data is not None else None,
        stdout=subprocess.PIPE, text=True, timeout=60, check=False,
    )
    payload = result.stdout
    if missing:
        headers, _, payload = payload.partition("\n\n")
        status = headers.split("\n", 1)[0].split()
        if len(status) >= 2 and status[1] == "404":
            return None
    require(result.returncode == 0,
            f"GitHub API {method} failed for {endpoint}. Check the API error above and retry.")
    return json.loads(payload)


def verify_tag(api, reference, tag, commit):
    obj = reference["object"]
    require(obj["type"] == "tag", f"{tag} already exists and must be an annotated tag")
    annotation = github(f"{api}/git/tags/{obj['sha']}")
    target = annotation["object"]
    require(target["type"] == "commit" and target["sha"] == commit,
            f"{tag} already points to a different commit")
    require(annotation["tag"] == tag, f"The annotation for {tag} names a different tag")


def missing_assets(release, expected):
    seen = set()
    for asset in release["assets"]:
        name = asset["name"]
        require(name in expected and name not in seen and asset["state"] == "uploaded"
                and asset["digest"] == expected[name],
                "GitHub release assets differ from the verified read-back")
        seen.add(name)
    return expected.keys() - seen


def verify_release(release, identity):
    require(all(release.get(field) == value for field, value in identity.items()),
            f"The GitHub release for {identity['tag_name']} differs from the verified release")


def publish(api, repository, commit, version, tag, expected, notes, assets):
    title = f"capstan {version}"
    prerelease = "-" in version.split("+", 1)[0]
    identity = {
        "tag_name": tag, "name": title, "body": notes, "target_commitish": commit,
        "prerelease": prerelease,
    }
    ref = f"{api}/git/ref/tags/{quote(tag, safe='')}"
    reference = github(ref, missing=True)
    if reference is not None:
        verify_tag(api, reference, tag, commit)

    # The collection includes drafts, so retries can resume an interrupted upload.
    pages = github(f"{api}/releases?per_page=100", paginate=True)
    matches = [release for page in pages for release in page if release["tag_name"] == tag]
    require(len(matches) <= 1, f"Multiple GitHub releases use {tag}")
    release = matches[0] if matches else None
    if release is not None:
        require(reference is not None, f"The existing GitHub release for {tag} has no tag ref")
        verify_release(release, identity)
        pending = missing_assets(release, expected)
        if not release["draft"]:
            require(not pending, f"The published GitHub release for {tag} is missing assets")
            print(f"GitHub release {tag} already matches {commit}")
            return

    if reference is None:
        annotation = github(f"{api}/git/tags", method="POST", data={
            "tag": tag, "message": title, "object": commit, "type": "commit",
        })
        github(f"{api}/git/refs", method="POST", data={
            "ref": f"refs/tags/{tag}", "sha": annotation["sha"],
        })
        verify_tag(api, github(ref), tag, commit)

    if release is None:
        release = github(f"{api}/releases", method="POST", data={**identity, "draft": True})
        verify_release(release, identity)
        pending = expected.keys()

    if pending:
        subprocess.run(
            ["gh", "release", "upload", tag, "--repo", repository,
             *(str(assets / name) for name in sorted(pending))],
            check=True, timeout=300,
        )
    endpoint = f"{api}/releases/{release['id']}"
    draft = github(endpoint)
    verify_release(draft, identity)
    require(draft["draft"] and not missing_assets(draft, expected),
            "GitHub draft must contain all verified assets before publication")
    fields = {"draft": False}
    if prerelease:
        fields["make_latest"] = "false"
    github(endpoint, method="PATCH", data=fields)
    published = github(endpoint)
    verify_release(published, identity)
    require(not published["draft"] and not missing_assets(published, expected),
            "GitHub release read-back did not match the verified assets")
    print(f"Published GitHub release {tag} at {commit} with {len(expected)} verified asset checksums")


if __name__ == "__main__":
    try:
        repository = os.environ["GITHUB_REPOSITORY"]
        commit = os.environ["RELEASE_COMMIT"]
        assets = Path(os.environ["RELEASE_ASSETS"])
        version, tag, hashes, notes = verified_release(commit, assets)
        publish(f"repos/{repository}", repository, commit, version, tag, hashes, notes, assets)
    except (ValueError, OSError, KeyError, tarfile.TarError, subprocess.SubprocessError) as error:
        raise SystemExit(f"::error::GitHub release refused: {error}") from None
