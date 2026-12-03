"""Read-only verification of a running Rudis release's embedded provenance."""

import argparse
import datetime
import json
import pathlib
import re
import sys
import urllib.error
import urllib.parse
import urllib.request


class VerificationError(ValueError):
    """A safe diagnostic that never includes response bodies or URL credentials."""


METADATA_FIELDS = (
    "version", "git_sha", "git_sha_full", "dirty", "build_time", "profile", "target"
)


def _json_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise VerificationError("duplicate JSON field")
        result[key] = value
    return result


def decode_json(data):
    try:
        return json.loads(data, object_pairs_hook=_json_object)
    except (UnicodeError, json.JSONDecodeError) as error:
        raise VerificationError("invalid JSON") from error


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def fetch_overview(url, timeout=5):
    try:
        parsed = urllib.parse.urlsplit(url)
        valid = parsed.scheme in ("http", "https") and parsed.hostname
        if not valid or parsed.username is not None or parsed.password is not None:
            raise VerificationError("overview URL must be HTTP(S) without credentials")
        if parsed.query or parsed.fragment:
            raise VerificationError("overview URL must not contain a query or fragment")
        with urllib.request.build_opener(_NoRedirect).open(url, timeout=timeout) as response:
            if response.status != 200:
                raise VerificationError("overview HTTP status is not 200")
            body = response.read(65_537)
            if len(body) > 65_536:
                raise VerificationError("overview response is too large")
        return decode_json(body)
    except VerificationError:
        raise
    except (OSError, ValueError, urllib.error.URLError) as error:
        raise VerificationError("overview HTTP request failed") from error


def validate_metadata(metadata, expected_commit, manifest=None):
    """Validate runtime fields, optionally against a previously verified manifest.

    A manifest comparison does not inspect the running process's executable bytes;
    deployments must separately verify the artifact's SHA-256 before installation.
    """
    if not isinstance(expected_commit, str) or not re.fullmatch(
        r"(?:[0-9a-fA-F]{12}|[0-9a-fA-F]{40})", expected_commit
    ):
        raise VerificationError("expected commit must contain 40 or 12 hexadecimal digits")
    expected_commit = expected_commit.lower()
    if not isinstance(metadata, dict):
        raise VerificationError("overview must be a JSON object")
    for field in METADATA_FIELDS:
        if field == "dirty":
            if type(metadata.get(field)) is not bool:
                raise VerificationError("dirty must be a JSON boolean")
        elif not isinstance(metadata.get(field), str) or not metadata[field]:
            raise VerificationError("missing or invalid build metadata field")
    if metadata["dirty"]:
        raise VerificationError("dirty builds are not deployable releases")
    if metadata["profile"] != "release":
        raise VerificationError("build profile is not release")
    if not re.fullmatch(r"[0-9a-f]{40}", metadata["git_sha_full"]):
        raise VerificationError("full Git SHA is invalid or unknown")
    if not re.fullmatch(r"[0-9a-f]{12,40}", metadata["git_sha"]):
        raise VerificationError("short Git SHA is invalid or unknown")
    if not metadata["git_sha_full"].startswith(metadata["git_sha"]):
        raise VerificationError("short and full Git SHA disagree")
    scope = "full" if len(expected_commit) == 40 else "prefix-only (12 hexadecimal digits)"
    if len(expected_commit) == 40:
        matches = metadata["git_sha_full"] == expected_commit
    else:
        matches = metadata["git_sha_full"].startswith(expected_commit)
    if not matches:
        raise VerificationError("running Git SHA does not match the expected commit")
    if not re.fullmatch(r"\d+\.\d+\.\d+(?:-[0-9A-Za-z.-]+)?(?:\+[0-9A-Za-z.-]+)?", metadata["version"]):
        raise VerificationError("package version is invalid")
    if not re.fullmatch(r"[A-Za-z0-9_]+(?:-[A-Za-z0-9_]+){2,}", metadata["target"]):
        raise VerificationError("build target is invalid or unknown")
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z", metadata["build_time"]):
        raise VerificationError("build time must be an ISO-8601 UTC timestamp")
    try:
        datetime.datetime.strptime(metadata["build_time"], "%Y-%m-%dT%H:%M:%SZ")
    except ValueError as error:
        raise VerificationError("build time is not a valid UTC date") from error
    if manifest is not None:
        if not isinstance(manifest, dict):
            raise VerificationError("manifest must be a JSON object")
        for field in METADATA_FIELDS:
            if type(manifest.get(field)) is not type(metadata[field]) or manifest[field] != metadata[field]:
                raise VerificationError("manifest and running metadata disagree")
        if type(manifest.get("binary_size_bytes")) is not int or manifest["binary_size_bytes"] <= 0:
            raise VerificationError("manifest binary size is invalid")
        if not isinstance(manifest.get("sha256"), str) or not re.fullmatch(r"[0-9a-f]{64}", manifest["sha256"]):
            raise VerificationError("manifest binary SHA-256 is invalid")
        if "source_sha" in manifest and manifest["source_sha"] != metadata["git_sha_full"]:
            raise VerificationError("manifest source SHA disagrees")
    return scope


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--overview-url", required=True)
    parser.add_argument("--expected-commit", required=True)
    parser.add_argument("--manifest", type=pathlib.Path)
    args = parser.parse_args(argv)
    try:
        manifest = None
        if args.manifest is not None:
            try:
                manifest = decode_json(args.manifest.read_bytes())
            except OSError as error:
                raise VerificationError("cannot read build manifest") from error
        metadata = fetch_overview(args.overview_url)
        scope = validate_metadata(metadata, args.expected_commit, manifest)
    except VerificationError as error:
        print(f"Build verification failed: {error}", file=sys.stderr)
        return 1
    print(f"Verified {scope} commit {metadata['git_sha_full']}; clean release {metadata['version']}.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
