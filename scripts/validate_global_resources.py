#!/usr/bin/env python3
# Unless explicitly stated otherwise all files in this repository are licensed under the Apache-2 License.
# Copyright 2026 Datadog, Inc.
"""Create isolated global-source fixtures and inspect actual LFO delivery with Azure CLI.

State is private, durable, and external to the checkout. Unknown ownership and
incomplete observations fail validation. This tool never changes runtime grants.
"""

from __future__ import annotations

import argparse
import ast
import contextlib
import copy
import fcntl
import hashlib
import json
import os
import re
import signal
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
import zipfile
from collections.abc import Callable, Iterator
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Any

SCHEMA = 2
HARNESS_SHA256 = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()
PINS = {
    "caj": "490c63e95cc46db09a5d27eff22bc546dc0af20b",
    "fa": "2e79fab6378ef62fe395f7e3468cda31ef0c94c2",
}
DEFAULT_BOOTSTRAP_REGISTRY = "datadoghq.azurecr.io"
TERMINAL = {"Succeeded", "Failed", "Canceled", "Cancelled", "Stopped"}
TASKS = ("resources_task", "scaling_task", "diagnostic_settings_task")
SECRET_KEYS = re.compile(
    r"secret|password|token|connectionstring|connection_string|accountkey|api.?key|sas",
    re.I,
)


class ValidationError(Exception):
    pass


class CLIError(ValidationError):
    def __init__(
        self,
        category: str,
        returncode: int = 1,
        error_code: str | None = None,
        *,
        command: list[str] | None = None,
        retry_after: float | None = None,
    ):
        code = f", code {error_code}" if error_code else ""
        super().__init__(f"Azure CLI failed ({category}{code}, exit {returncode}); raw output withheld")
        self.category = category
        self.context = resource_read_context(command or [])
        self.retry_after = retry_after


def cli_retry_after(stderr: str) -> float | None:
    match = re.search(r"(?im)^[ \t]*['\"]?Retry-After['\"]?[ \t]*:[ \t]*([^\r\n]{1,128})[ \t]*$", stderr)
    if match is None:
        return None
    value = match[1].strip().strip("'\"")
    try:
        if value.isascii() and value.isdecimal():
            return float(value)
        retry_at = parsedate_to_datetime(value)
        if retry_at.tzinfo is not None:
            return max(0, retry_at.timestamp() - time.time())
    except (ValueError, TypeError, OverflowError):
        pass
    return None


def resource_read_context(args: list[str]) -> dict[str, str]:
    if args[:2] not in (["resource", "show"], ["resource", "list"]):
        return {}
    context = {"operation": " ".join(args[:2])}

    def value(flag: str) -> str:
        return args[args.index(flag) + 1] if args.count(flag) == 1 and args.index(flag) + 1 < len(args) else ""

    target = (
        value("--ids")
        if args[1] == "show"
        else "/subscriptions/" + value("--subscription") + "/resourceGroups/" + value("--resource-group")
    )
    if len(target) <= 2048 and re.fullmatch(
        r"/subscriptions/[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}/resourceGroups/[a-z0-9_().-]+"
        r"(?:/providers/[a-z0-9_.-]+(?:/[a-z0-9_().-]+)+)?",
        target,
        re.I,
    ):
        context["target"] = target
    return context


def digest(value: Any) -> str:
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def file_digest(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def buffer_input(row: dict[str, Any]) -> dict[str, Any]:
    return {
        key: value
        for key, value in row.items()
        if key not in {"cursor", "cursor_present", "acknowledged_bytes", "acknowledgement_evidence", "stable_input"}
    }


def buffer_acknowledgement_key(storage: str, row: dict[str, Any]) -> str:
    return digest([storage.lower(), {key: row[key] for key in ("container", "blob", "bytes", "etag", "last_modified")}])


def registry_manifest_digest(reference: str) -> str:
    host, repository = reference.split("/", 1)
    repository, tag = repository.rsplit(":", 1)
    request = urllib.request.Request(
        "https://" + host + "/v2/" + repository + "/manifests/" + tag,
        headers={
            "Accept": "application/vnd.oci.image.index.v1+json, application/vnd.oci.image.manifest.v1+json, application/vnd.docker.distribution.manifest.list.v2+json, application/vnd.docker.distribution.manifest.v2+json"
        },
    )
    try:
        try:
            response = urllib.request.urlopen(request, timeout=30)
        except urllib.error.HTTPError as exc:
            if exc.code != 401:
                raise
            challenge = (exc.headers or {}).get("WWW-Authenticate", "")
            params = dict(re.findall(r'(\w+)="([^"]*)"', challenge))
            scope = "repository:" + repository + ":pull"
            if (
                not challenge.lower().startswith("bearer ")
                or params.get("realm") != "https://" + host + "/oauth2/token"
                or params.get("service", host) != host
                or params.get("scope", scope) != scope
            ):
                raise ValidationError("Untrusted anonymous registry challenge") from None
            url = params["realm"] + "?" + urllib.parse.urlencode({"service": host, "scope": scope})
            with urllib.request.urlopen(urllib.request.Request(url), timeout=30) as authorization:
                encoded = authorization.read(65537)
            if len(encoded) > 65536:
                raise ValidationError("Anonymous registry authorization response exceeds its bound") from None
            authorization_data = json.loads(encoded)
            token = (
                authorization_data.get("token") or authorization_data.get("access_token")
                if isinstance(authorization_data, dict)
                else None
            )
            if not isinstance(token, str) or not token or "\r" in token or "\n" in token:
                raise ValidationError("Anonymous registry authorization response lacks a valid token") from None
            request.add_unredirected_header("Authorization", "Bearer " + token)
            response = urllib.request.urlopen(request, timeout=30)
        with response:
            payload = response.read(8 * 1024 * 1024 + 1)
            expected = response.headers.get("Docker-Content-Digest")
    except (urllib.error.URLError, OSError):
        raise ValidationError("Cannot resolve bootstrap registry manifest with existing anonymous access") from None
    observed = "sha256:" + hashlib.sha256(payload).hexdigest()
    manifest = json.loads(payload)
    if (
        len(payload) > 8 * 1024 * 1024
        or expected != observed
        or not isinstance(manifest, dict)
        or manifest.get("schemaVersion") != 2
        or manifest.get("mediaType")
        not in {
            "application/vnd.oci.image.index.v1+json",
            "application/vnd.oci.image.manifest.v1+json",
            "application/vnd.docker.distribution.manifest.list.v2+json",
            "application/vnd.docker.distribution.manifest.v2+json",
        }
    ):
        raise ValidationError("Bootstrap manifest content does not match its registry digest")
    return observed


def buffer_source_id(name: str) -> str:
    # Match the hourly path consumed by forwarder/internal/storage/blobs.go.
    return (
        name[11:-37].lower()
        if re.fullmatch(r"resourceId=/.+/y=\d{4}/m=\d{2}/d=\d{2}/h=\d{2}/m=\d{2}/PT1H\.json", name, re.I)
        else ""
    )


def redact(value: Any) -> Any:
    if isinstance(value, dict):
        secret_value = bool(SECRET_KEYS.search(str(value.get("name", ""))))
        return {
            k: "<redacted>" if SECRET_KEYS.search(k) or (secret_value and k in {"value", "secureValue"}) else redact(v)
            for k, v in value.items()
        }
    if isinstance(value, list):
        return [redact(v) for v in value]
    if isinstance(value, str):
        return re.sub(r"https://[^\s\"']+\?[^\s\"']+", "<redacted-url>", value)
    return value


def atomic_json(path: Path, data: Any) -> None:
    fd, name = tempfile.mkstemp(dir=path.parent, prefix=".state-")
    try:
        with os.fdopen(fd, "w") as handle:
            json.dump(data, handle, indent=2, sort_keys=True)
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(name, path)
        directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
    finally:
        Path(name).unlink(missing_ok=True)


def probe_records(
    value: Any, source: str, endpoint: str, window: dict[str, str], depth: int = 0
) -> list[dict[str, str]]:
    """Select original Azure events after the induced failure/restoration cutoffs."""
    if depth > 8:
        return []
    if isinstance(value, str):
        try:
            decoder = json.JSONDecoder()
            remaining, documents = value.lstrip(), []
            while remaining:
                document, end = decoder.raw_decode(remaining)
                documents.append(document)
                remaining = remaining[end:].lstrip()
            value = documents
        except ValueError:
            return []
    if isinstance(value, list):
        return [record for child in value for record in probe_records(child, source, endpoint, window, depth + 1)]
    if not isinstance(value, dict):
        return []
    lowered = {key.lower(): item for key, item in value.items()}
    timestamp = lowered.get("time")
    if (
        str(lowered.get("resourceid", "")).lower() == source.lower()
        and isinstance(timestamp, str)
        and endpoint in json.dumps(value)
    ):
        try:
            emitted = datetime.fromisoformat(timestamp.replace("Z", "+00:00"))
            down = datetime.fromisoformat(window["down_requested_at"])
            restored = datetime.fromisoformat(window["up_requested_at"])
            if emitted.tzinfo is None:
                return []
        except (ValueError, KeyError):
            return []
        payload = json.dumps(value)
        for status in ("Down", "Up"):
            valid = down <= emitted < restored if status == "Down" else emitted >= restored
            if valid and re.search(r'"status"\s*:\s*"' + status + '"', payload, re.I):
                return [{"status": status, "time": timestamp}]
        return []
    return [
        record
        for key in ("records", "attributes", "message")
        if key in lowered
        for record in probe_records(lowered[key], source, endpoint, window, depth + 1)
    ]


def delivery_event_matches(
    item: dict[str, Any], marker: str, required_tags: set[str], origins: set[tuple[str, str]]
) -> bool:
    attributes = item.get("attributes", {})
    if not isinstance(attributes, dict):
        return False
    tags = attributes.get("tags", [])
    fields = attributes.get("attributes", {})
    if not isinstance(fields, dict):
        return False
    container, blob = fields.get("originContainer"), fields.get("originBlob")
    return (
        isinstance(tags, list)
        and all(isinstance(tag, str) for tag in tags)
        and required_tags <= set(tags)
        and isinstance(container, str)
        and isinstance(blob, str)
        and (container, blob) in origins
        and marker in json.dumps(attributes)
    )


class Azure:
    READ_OPERATIONS = frozenset(
        {
            ("account", "show"),
            ("acr", "repository", "show"),
            ("acr", "show"),
            ("cloud", "show"),
            ("containerapp", "job", "execution", "list"),
            ("deployment", "sub", "list"),
            ("extension", "list"),
            ("functionapp", "config", "appsettings", "list"),
            ("functionapp", "function", "list"),
            ("functionapp", "keys", "list"),
            ("functionapp", "show"),
            ("group", "show"),
            ("monitor", "activity-log", "list"),
            ("monitor", "diagnostic-settings", "categories", "list"),
            ("monitor", "diagnostic-settings", "list"),
            ("network", "traffic-manager", "endpoint", "show"),
            ("policy", "assignment", "list"),
            ("provider", "show"),
            ("resource", "list"),
            ("resource", "show"),
            ("role", "assignment", "list"),
            ("role", "definition", "list"),
            ("storage", "account", "keys", "list"),
            ("storage", "account", "show"),
            ("storage", "blob", "exists"),
            ("storage", "blob", "list"),
            ("storage", "blob", "show"),
            ("storage", "container", "list"),
            ("webapp", "list-runtimes"),
        }
    )

    def __init__(self, timeout: int):
        self.timeout = timeout

    @classmethod
    def _read_only(cls, args: list[str]) -> bool:
        operation = tuple(args[: next((i for i, value in enumerate(args) if value.startswith("--")), len(args))])
        if operation in cls.READ_OPERATIONS:
            return True
        if operation == ("storage", "blob", "download"):
            return (
                args.count("--overwrite") == 1
                and args.index("--overwrite") + 1 < len(args)
                and args[args.index("--overwrite") + 1].lower() == "true"
                and not any(value.startswith("--ov") and value != "--overwrite" for value in args)
            )
        return (
            operation == ("rest",)
            and args.count("--method") == 1
            and args.index("--method") + 1 < len(args)
            and args[args.index("--method") + 1].lower() == "get"
            and not any(
                (value.startswith("--m") and value != "--method") or value.startswith(("-m", "--b", "-b"))
                for value in args
            )
        )

    def __call__(self, args: list[str]) -> Any:
        if not self._read_only(args):
            return self._run(args)
        deadline = time.monotonic() + self.timeout
        for attempt in range(4):
            remaining = self.timeout if attempt == 0 else deadline - time.monotonic()
            if remaining <= 0:
                raise CLIError("timeout", command=args)
            try:
                return self._run(args, timeout=remaining)
            except CLIError as exc:
                if attempt == 3:
                    raise
                if exc.category == "throttled":
                    delay = max(1, exc.retry_after if exc.retry_after is not None else 60 * 2**attempt)
                elif exc.category == "service-unavailable":
                    delay = max(1, exc.retry_after if exc.retry_after is not None else 2**attempt)
                elif exc.category in {"name-resolution", "connection-interrupted"}:
                    delay = 2**attempt
                else:
                    raise
                if delay >= deadline - time.monotonic():
                    raise
                time.sleep(delay)

    def _run(self, args: list[str], *, timeout: float | None = None) -> Any:
        try:
            process = subprocess.Popen(
                ["az", *args, "--only-show-errors", "--output", "json"],
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                start_new_session=True,
            )
        except FileNotFoundError:
            raise CLIError("Azure CLI unavailable", command=args) from None
        try:
            stdout, stderr = process.communicate(timeout=self.timeout if timeout is None else timeout)
        except BaseException as exc:
            previous = {sig: signal.signal(sig, signal.SIG_IGN) for sig in (signal.SIGINT, signal.SIGTERM)}
            try:
                with contextlib.suppress(ProcessLookupError):
                    os.killpg(process.pid, signal.SIGTERM)
                try:
                    process.communicate(timeout=5)
                except subprocess.TimeoutExpired:
                    with contextlib.suppress(ProcessLookupError):
                        os.killpg(process.pid, signal.SIGKILL)
                    process.communicate()
            finally:
                for sig, handler in previous.items():
                    signal.signal(sig, handler)
            if isinstance(exc, subprocess.TimeoutExpired):
                raise CLIError("timeout", command=args) from None
            raise
        if process.returncode:
            rest_code = None
            if stderr.startswith("ERROR: Not Found("):
                with contextlib.suppress(ValueError, AttributeError, TypeError):
                    body, _ = json.JSONDecoder().raw_decode(stderr[len("ERROR: Not Found(") :])
                    rest_code = body.get("error", {}).get("code")
            if not isinstance(rest_code, str):
                rest_code = None
            absent_codes = {
                "ResourceNotFound",
                "ResourceGroupNotFound",
                "ParentResourceNotFound",
                "DeploymentNotFound",
                "RoleAssignmentNotFound",
                "RoleDefinitionDoesNotExist",
            }
            code = re.search(r"(?m)^Code: ([A-Za-z][A-Za-z0-9_.-]*)\s*$", stderr)
            error_code = code.group(1) if code else rest_code
            job_absent = (
                error_code == "ContainerAppsJobNotFound"
                and args[:2] == ["resource", "show"]
                and re.fullmatch(
                    r"/subscriptions/[^/]+/resourceGroups/[^/]+/providers/Microsoft\.App/jobs/[^/]+",
                    resource_read_context(args).get("target", ""),
                    re.I,
                )
                is not None
            )
            security_error = re.search(
                r"SSL(?:Error|CertVerificationError)|CERTIFICATE_VERIFY_FAILED|AuthenticationFailed|InvalidAuthenticationToken|ExpiredAuthenticationToken|\b401\b",
                stderr,
                re.I,
            )
            category = (
                "forbidden"
                if re.search(r"AuthorizationFailed|Forbidden|\b403\b", stderr, re.I)
                else "command-error"
                if security_error
                else "service-unavailable"
                if error_code == "ServiceUnavailable"
                or re.search(
                    r"(?m)^(?:ERROR:\s*Service Unavailable(?:\(|\s*$)|azure\.cli\.core\.azclierror\.HTTPError:\s*Service Unavailable\()",
                    stderr,
                )
                else "throttled"
                if re.search(r"(?m)^ERROR:\s*Too Many Requests(?:\(|\s*$)", stderr)
                else "not-found"
                if job_absent
                or rest_code in absent_codes
                or re.search(
                    r"\((?:ResourceNotFound|ResourceGroupNotFound|ParentResourceNotFound|DeploymentNotFound|RoleAssignmentNotFound|RoleDefinitionDoesNotExist)\)",
                    stderr,
                )
                else "connection-interrupted"
                if (
                    "connection aborted" in stderr.lower()
                    and re.search(r"RemoteDisconnected|ConnectionResetError|connection reset", stderr, re.I)
                )
                or (
                    "NewConnectionError" in stderr
                    and re.search(r"\[Errno 101\]\s+Network is unreachable", stderr, re.I)
                )
                else "name-resolution"
                if "NameResolutionError" in stderr and "failed to resolve" in stderr.lower()
                else "command-error"
            )
            raise CLIError(
                category,
                process.returncode,
                error_code if code or rest_code in absent_codes or job_absent else None,
                command=args,
                retry_after=cli_retry_after(stderr) if category in {"throttled", "service-unavailable"} else None,
            )
        try:
            result = json.loads(stdout) if stdout.strip() else None
        except ValueError:
            raise CLIError("non-JSON response", command=args) from None
        if (
            args[:4] == ["network", "traffic-manager", "profile", "create"]
            and isinstance(result, dict)
            and set(result) == {"TrafficManagerProfile"}
        ):
            return result["TrafficManagerProfile"]
        return result


def validate_config(config: dict[str, Any]) -> None:
    required = {
        "cloud",
        "tenant_id",
        "management_group",
        "subscriptions",
        "region",
        "fixture_groups",
        "control_plane_group",
        "mode",
        "scenario",
        "installer_checkout",
        "baseline",
        "candidate",
        "operator",
        "release_owner",
        "cli_version",
        "extensions",
        "node_runtime",
        "deadlines",
        "datadog_site",
        "datadog_api_key_env",
        "datadog_app_key_env",
    }
    if missing := required - config.keys():
        raise ValidationError(f"Missing configuration fields: {', '.join(sorted(missing))}")
    if unknown := config.keys() - required - {"recovery", "bootstrap_registry"}:
        raise ValidationError(f"Unknown configuration fields: {sorted(unknown)}")
    if "bootstrap_registry" in config and (
        not isinstance(config["bootstrap_registry"], str)
        or not re.fullmatch(
            r"[a-z0-9]+(?:[.-][a-z0-9]+)*(?::[0-9]+)?(?:/[a-z0-9]+(?:[._/-][a-z0-9]+)*)?",
            config["bootstrap_registry"],
        )
    ):
        raise ValidationError("Bootstrap registry must be an existing image-registry prefix without credentials")

    def fields(value: Any, required_fields: set[str], optional_fields: set[str] | None = None) -> None:
        if (
            not isinstance(value, dict)
            or required_fields - value.keys()
            or value.keys() - required_fields - (optional_fields or set())
        ):
            raise ValidationError("Invalid nested configuration fields")

    for key in required - {
        "subscriptions",
        "fixture_groups",
        "baseline",
        "candidate",
        "operator",
        "extensions",
        "deadlines",
    }:
        if not isinstance(config[key], str) or not config[key]:
            raise ValidationError("Configuration string fields must be nonempty strings")
    if not isinstance(config["subscriptions"], list) or not isinstance(config["fixture_groups"], list):
        raise ValidationError("Subscriptions and fixture groups must be lists")
    if not isinstance(config["extensions"], dict) or any(
        not isinstance(name, str)
        or SECRET_KEYS.search(name)
        or not re.fullmatch(r"[a-z0-9][a-z0-9_-]*", name)
        or not isinstance(version, str)
        or not re.fullmatch(r"[0-9][A-Za-z0-9.+-]{0,50}", version)
        for name, version in config["extensions"].items()
    ):
        raise ValidationError("Extensions must map installed extension names to version strings")
    if not re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+", config["cli_version"]):
        raise ValidationError("Provide an exact CLI version")
    fields(config["operator"], {"type", "name"})
    if (
        config["operator"]["type"] not in {"user", "servicePrincipal"}
        or not isinstance(config["operator"]["name"], str)
        or not config["operator"]["name"]
    ):
        raise ValidationError("Provide the existing Azure CLI operator name and type")
    fields(config["deadlines"], {"command", "provision", "export", "delete"})
    config["tenant_id"] = str(uuid.UUID(config["tenant_id"]))
    config["subscriptions"] = [str(uuid.UUID(sub)) for sub in config["subscriptions"]]
    subscriptions = config["subscriptions"]
    if len(subscriptions) not in {1, 2} or len(set(subscriptions)) != len(subscriptions):
        raise ValidationError("Provide one or two distinct source subscriptions")
    if config["mode"] not in PINS or config["scenario"] not in {
        "upgrade",
        "fresh",
        "recovery",
    }:
        raise ValidationError("Invalid mode or scenario")
    if config["scenario"] == "recovery" and "recovery" not in config:
        raise ValidationError("Recovery scenarios require an immutable recovery artifact")
    if len(config["fixture_groups"]) != 2 or len({name.lower() for name in config["fixture_groups"]}) != 2:
        raise ValidationError("Provide distinct fixture groups for A and B")
    for name in [
        config["management_group"],
        config["control_plane_group"],
        *config["fixture_groups"],
    ]:
        if not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_.-]{2,62}", name):
            raise ValidationError("Invalid management group or resource group name")
    if config["control_plane_group"].lower() in {name.lower() for name in config["fixture_groups"]}:
        raise ValidationError("Keep fixture and control-plane resource groups distinct")
    if not re.fullmatch(r"[a-z0-9]+", config["region"]) or config["region"] == "global":
        raise ValidationError("Provide a lowercase physical lab region")
    for deadline in ("command", "provision", "export", "delete"):
        value = config["deadlines"].get(deadline)
        if not isinstance(value, int) or isinstance(value, bool) or not 1 <= value <= 14400:
            raise ValidationError("Deadlines must be finite seconds between 1 and 14400")
    for key in ("datadog_api_key_env", "datadog_app_key_env"):
        if not re.fullmatch(r"[A-Z][A-Z0-9_]*", config[key]):
            raise ValidationError("Credentials must be environment-variable references")
    if config["datadog_site"] not in {
        "datadoghq.com",
        "datadoghq.eu",
        "us3.datadoghq.com",
        "us5.datadoghq.com",
        "ap1.datadoghq.com",
        "ap2.datadoghq.com",
        "ddog-gov.com",
    }:
        raise ValidationError("Unsupported Datadog site")
    for phase in (
        "baseline",
        "candidate",
        *(["recovery"] if "recovery" in config else []),
    ):
        artifacts = config[phase]
        fields(artifacts, {"revision", "initial_run"}, {"revision_basis", "zips", "images"})
        if "revision_basis" in artifacts and not isinstance(artifacts["revision_basis"], str):
            raise ValidationError("Artifact revision basis must be a nonsecret string")
        if "zips" in artifacts:
            fields(artifacts["zips"], set(TASKS))
        if "images" in artifacts:
            fields(artifacts["images"], set(TASKS))
        if not re.fullmatch(r"[a-f0-9]{40}", artifacts["revision"]):
            raise ValidationError("Artifacts require an exact source revision")
        for item in [artifacts["initial_run"], *artifacts.get("zips", {}).values()]:
            fields(item, {"path", "sha256"})
            if not isinstance(item["path"], str) or "://" in item["path"]:
                raise ValidationError("Artifacts require local paths without embedded credentials")
            if not re.fullmatch(r"[a-f0-9]{64}", item["sha256"]):
                raise ValidationError("Artifacts require SHA-256 digests")
        for image in artifacts.get("images", {}).values():
            if not isinstance(image, str) or not re.fullmatch(r"[a-z0-9./:_-]+@sha256:[a-f0-9]{64}", image):
                raise ValidationError("Task images must be pinned by digest")
        if config["mode"] == "caj" and set(artifacts.get("images", {})) != set(TASKS):
            raise ValidationError("Supply all three task images")
        if config["mode"] == "fa" and set(artifacts.get("zips", {})) != set(TASKS):
            raise ValidationError("Supply all three Function App zips")


@contextlib.contextmanager
def locked_run(run_dir: Path) -> Iterator[None]:
    repo = Path(__file__).resolve().parents[1]
    run_dir = run_dir.resolve()
    if run_dir == repo or repo in run_dir.parents:
        raise ValidationError("Keep run state outside the repository")
    run_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
    if run_dir.stat().st_mode & 0o077:
        raise ValidationError("Run directory must be private (chmod 700)")
    with (run_dir / "lock").open("a") as handle:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise ValidationError("Another process owns this run") from None
        yield


class Lab:
    def __init__(
        self,
        run_dir: Path,
        config: dict[str, Any] | None = None,
        az: Callable[[list[str]], Any] | None = None,
    ):
        if config is not None:
            normalized_config: dict[str, Any] = json.loads(json.dumps(config))
            validate_config(normalized_config)
            config = normalized_config
        self.root = run_dir
        self.path = run_dir / "state.json"
        if self.path.exists():
            self.state = json.loads(self.path.read_text())
            if (
                type(self.state["schema"]) is not int
                or self.state["schema"] not in {1, SCHEMA}
                or digest(self.state["config"]) != self.state["config_digest"]
            ):
                raise ValidationError("Invalid or changed run state")
            if config is not None and digest(config) != self.state["config_digest"]:
                raise ValidationError("Run directory is sealed to a different configuration")
            if self.state["schema"] != SCHEMA:
                self.state.setdefault("migrations", []).append(
                    {"from": self.state["schema"], "to": SCHEMA, "at": datetime.now(UTC).isoformat()}
                )
                self.state["schema"] = SCHEMA
        else:
            if config is None:
                raise ValidationError("No recorded run")
            validate_config(config)
            self.state = {
                "schema": SCHEMA,
                "run_id": uuid.uuid4().hex[:12],
                "config": config,
                "config_digest": digest(config),
                "operations": [],
                "evidence": {},
                "groups": {},
                "sources": {},
                "phase": "new",
            }
            self.save()
        validate_config(self.state["config"])
        self.config = self.state["config"]
        self.az = az or Azure(self.config["deadlines"]["command"])
        self.sub_a, self.sub_b = (
            self.config["subscriptions"][0],
            self.config["subscriptions"][-1],
        )
        self.run_id = self.state["run_id"]
        self._storage_keys: dict[str, str] = {}
        self.state.setdefault("invocations", []).append(
            {
                "harness_sha256": HARNESS_SHA256,
                "started_at": datetime.now(UTC).isoformat(),
                "pid": os.getpid(),
            }
        )
        self.save()

    def save(self) -> None:
        atomic_json(self.path, self.state)

    def evidence(self, name: str, value: Any) -> None:
        self.state["evidence"][name] = redact(value)
        self.save()

    @contextlib.contextmanager
    def cleanup_hold(self, key: str, reason: str) -> Iterator[None]:
        self.state.setdefault("cleanup_holds", {})[key] = {"since": datetime.now(UTC).isoformat(), "reason": reason}
        self.save()
        try:
            yield
        except BaseException as exc:
            self.state["cleanup_holds"][key]["reason"] = (
                str(exc) if isinstance(exc, ValidationError) else type(exc).__name__
            )
            self.save()
            raise
        else:
            self.state["cleanup_holds"].pop(key)
            if not self.state["cleanup_holds"]:
                self.state.pop("cleanup_holds")
            self.save()

    def mutate(self, label: str, target: str, args: list[str]) -> Any:
        if len(args) >= 3 and args[0] == "deployment" and args[2] == "create":
            self.state["deployment_reconciled"] = False
        operation = {
            "label": label,
            "target": target,
            "started": datetime.now(UTC).isoformat(),
            "status": "intent",
        }
        self.state["operations"].append(operation)
        self.save()
        try:
            result = self.az(args)
        except BaseException:
            operation["status"] = "uncertain"
            self.save()
            raise
        operation["status"] = "complete"
        operation["finished"] = datetime.now(UTC).isoformat()
        if isinstance(result, dict) and isinstance(result.get("id"), str):
            operation["returned_id"] = result["id"]
        self.save()
        return result

    def context(self) -> None:
        cloud = self.az(["cloud", "show"])
        if cloud["name"] != self.config["cloud"]:
            raise ValidationError("Azure cloud differs from the recorded run")
        for sub in self.config["subscriptions"]:
            account = self.az(["account", "show", "--subscription", sub])
            if (
                account["id"].lower() != sub.lower()
                or account["tenantId"].lower() != self.config["tenant_id"].lower()
                or account.get("state") != "Enabled"
                or account["user"] != self.config["operator"]
            ):
                raise ValidationError("Azure tenant, subscription, or operator differs from the recorded run")
        self.cloud = cloud

    def installer_group_ids(self) -> list[str]:
        return list(dict.fromkeys(self.rg(sub, self.config["control_plane_group"]) for sub in (self.sub_b, self.sub_a)))

    def group_ids(self) -> list[str]:
        fixtures = [self.rg(sub, group) for sub, group in zip((self.sub_a, self.sub_b), self.config["fixture_groups"])]
        return [*self.installer_group_ids(), *fixtures]

    @staticmethod
    def rg(subscription: str, name: str) -> str:
        return f"/subscriptions/{subscription}/resourceGroups/{name}"

    def exists(self, resource_id: str) -> bool:
        try:
            if re.fullmatch(r"/subscriptions/[^/]+/resourceGroups/[^/]+", resource_id, re.I):
                self.az(
                    [
                        "group",
                        "show",
                        "--subscription",
                        resource_id.split("/")[2],
                        "--name",
                        resource_id.split("/")[-1],
                    ]
                )
            else:
                self.az(["resource", "show", "--ids", resource_id])
            return True
        except CLIError as exc:
            if exc.category == "not-found":
                return False
            raise

    def wait(self, probe: Callable[[], bool], seconds: int) -> None:
        deadline = time.monotonic() + seconds
        while True:
            if probe():
                return
            if time.monotonic() >= deadline:
                raise ValidationError("Observation deadline expired")
            time.sleep(min(5, max(0, deadline - time.monotonic())))

    def artifact(self, phase: str, kind: str, task: str | None = None) -> Path:
        item = self.config[phase][kind]
        if task:
            item = item[task]
        path = Path(item["path"]).resolve(strict=True)
        if file_digest(path) != item["sha256"]:
            raise ValidationError(f"Artifact digest mismatch: {phase}/{kind}/{task}")
        return path

    def qa(self) -> None:
        self.context()
        if self.config["cloud"] != "AzureCloud":
            raise ValidationError("The existing lfoqa artifact store is in AzureCloud")
        phases = ("candidate", *(["recovery"] if "recovery" in self.config else []))
        for phase in phases:
            self.evidence("qa-" + phase, {"complete": False, "attempt_started_at": datetime.now(UTC).isoformat()})
        account_id = self.rg(self.sub_b, "lfo-qa") + "/providers/Microsoft.Storage/storageAccounts/lfoqa"
        account = self.az(["storage", "account", "show", "--ids", account_id, "--subscription", self.sub_b])
        if (
            account.get("id", "").lower() != account_id.lower()
            or account.get("primaryEndpoints", {}).get("blob") != "https://lfoqa.blob.core.windows.net/"
        ):
            raise ValidationError("QA storage differs from the existing lfoqa account")
        for phase in phases:
            artifacts = self.config[phase]
            version = artifacts["revision"][:12] + "-" + phase
            prefix = "global-resource-support/" + version
            proof: dict[str, Any] = {
                "source_revision": artifacts["revision"],
                "version": version,
                "account_id": account_id,
                "complete": False,
                "blobs": [],
                "images": [],
                "scope": "QA download/digest equality only; no publication or runtime acceptance claim",
            }
            self.evidence("qa-" + phase, proof)
            files = [("initial_run.sh", self.artifact(phase, "initial_run"), artifacts["initial_run"]["sha256"])]
            files += [
                (task + ".zip", self.artifact(phase, "zips", task), artifacts["zips"][task]["sha256"])
                for task in artifacts.get("zips", {})
            ]
            with self.storage_auth(self.sub_b, "lfo-qa", "lfoqa"):
                for filename, local, expected in files:
                    blob = prefix + "/" + filename
                    args = [
                        "--subscription",
                        self.sub_b,
                        "--account-name",
                        "lfoqa",
                        "--auth-mode",
                        "key",
                        "--container-name",
                        "lfo",
                        "--name",
                        blob,
                    ]
                    detail = self.az(["storage", "blob", "show", *args])
                    etag = detail.get("properties", {}).get("etag")
                    if not isinstance(etag, str) or not etag or etag.strip() == "*":
                        raise ValidationError("QA blob lacks an exact ETag")
                    fd, name = tempfile.mkstemp(dir=self.root, prefix=".parameters-qa-", suffix=".artifact")
                    os.close(fd)
                    try:
                        self.az(
                            [
                                "storage",
                                "blob",
                                "download",
                                *args,
                                "--if-match",
                                etag,
                                "--file",
                                name,
                                "--overwrite",
                                "true",
                            ]
                        )
                        observed = file_digest(Path(name))
                        if observed != expected or file_digest(local) != expected:
                            raise ValidationError("QA download differs from the sealed local artifact: " + filename)
                    finally:
                        Path(name).unlink(missing_ok=True)
                    proof["blobs"].append(
                        {
                            "name": blob,
                            "etag": etag,
                            "sha256": observed,
                            "observed_at": datetime.now(UTC).isoformat(),
                        }
                    )
                    self.evidence("qa-" + phase, proof)
            if artifacts.get("images"):
                registry = self.az(["acr", "show", "--name", "lfoqa", "--subscription", self.sub_b])
                if (
                    registry.get("id", "").lower()
                    != (
                        self.rg(self.sub_b, "lfo-qa") + "/providers/Microsoft.ContainerRegistry/registries/lfoqa"
                    ).lower()
                    or registry.get("loginServer") != "lfoqa.azurecr.io"
                ):
                    raise ValidationError("QA registry differs from the existing lfoqa registry")
                proof["registry"] = {
                    "id": registry["id"],
                    "login_server": registry["loginServer"],
                    "anonymous_pull_enabled": registry.get("anonymousPullEnabled"),
                }
                for task, image in artifacts["images"].items():
                    expected_repository = prefix + "/" + task.removesuffix("_task").replace("_", "-") + "-task"
                    expected_prefix = "lfoqa.azurecr.io/" + expected_repository + "@sha256:"
                    if not image.startswith(expected_prefix):
                        raise ValidationError("QA images require the versioned candidate/recovery repository")
                    expected_digest = image.rsplit("@", 1)[1]
                    manifest = self.az(
                        [
                            "acr",
                            "repository",
                            "show",
                            "--name",
                            "lfoqa",
                            "--subscription",
                            self.sub_b,
                            "--image",
                            image.split("/", 1)[1],
                        ]
                    )
                    if manifest.get("digest") != expected_digest:
                        raise ValidationError("QA registry digest differs from the sealed runtime image")
                    proof["images"].append(
                        {
                            "task": task,
                            "image": image,
                            "digest": expected_digest,
                            "observed_at": datetime.now(UTC).isoformat(),
                        }
                    )
                    self.evidence("qa-" + phase, proof)
            proof.update(complete=True, observed_at=datetime.now(UTC).isoformat())
            self.evidence("qa-" + phase, proof)

    def installer(self) -> Path:
        checkout = Path(self.config["installer_checkout"]).resolve(strict=True)
        result = subprocess.run(
            ["git", "-C", str(checkout), "rev-parse", "HEAD"],
            capture_output=True,
            text=True,
            check=True,
        )
        if result.stdout.strip() != PINS[self.config["mode"]]:
            raise ValidationError("Installer checkout does not match the mode's pinned revision")
        dirty = subprocess.run(
            [
                "git",
                "-C",
                str(checkout),
                "status",
                "--porcelain",
                "--untracked-files=all",
                "--",
                "azure/logging_install/bicep",
            ],
            capture_output=True,
            text=True,
            check=True,
        )
        if dirty.stdout:
            raise ValidationError("Installer templates must be unmodified")
        return checkout / "azure/logging_install/bicep"

    def datadog_search(self, payload: dict[str, Any]) -> dict[str, Any]:
        request = urllib.request.Request(
            f"https://api.{self.config['datadog_site']}/api/v2/logs/events/search",
            data=json.dumps(payload).encode(),
            headers={
                "Content-Type": "application/json",
                "DD-API-KEY": os.environ[self.config["datadog_api_key_env"]],
                "DD-APPLICATION-KEY": os.environ[self.config["datadog_app_key_env"]],
            },
        )
        try:
            with urllib.request.urlopen(request, timeout=30) as response:
                result = json.load(response)
        except (urllib.error.URLError, OSError):
            raise ValidationError("Datadog Logs Search authorization/read failed; raw output withheld") from None
        if not isinstance(result, dict) or not isinstance(result.get("data"), list):
            raise ValidationError("Invalid Datadog Logs Search response")
        return result

    def observe_constraints(self) -> dict[str, Any]:
        observations = {}
        for sub in self.config["subscriptions"]:
            quotas = {}
            for namespace, version in (
                ("Microsoft.Web", "2025-05-01"),
                ("Microsoft.App", "2026-01-01"),
            ):
                url = self.rest_url(
                    f"/subscriptions/{sub}/providers/{namespace}/locations/{self.config['region']}/usages",
                    version,
                )
                page = self.az(["rest", "--method", "get", "--url", url, "--subscription", sub])
                if page.get("nextLink"):
                    raise ValidationError("Quota observation is incomplete")
                quotas[namespace] = [
                    {key: entry.get("properties", entry).get(key) for key in ("name", "unit", "currentValue", "limit")}
                    for entry in page["value"]
                ]
            for namespace, required in (
                ("Microsoft.Web", "B1"),
                ("Microsoft.App", "ManagedEnvironmentCount"),
            ):
                matches = [
                    row
                    for row in quotas[namespace]
                    if (row["name"].get("value") if isinstance(row["name"], dict) else row["name"]) == required
                ]
                if (
                    len(matches) != 1
                    or not isinstance(matches[0]["limit"], int | float)
                    or not isinstance(matches[0]["currentValue"], int | float)
                ):
                    raise ValidationError("Cannot establish quota for " + required)
                row = matches[0]
                if row["limit"] >= 0 and row["currentValue"] >= row["limit"]:
                    raise ValidationError("No existing quota headroom for " + required + " in " + sub)
            policies = self.az(
                [
                    "policy",
                    "assignment",
                    "list",
                    "--scope",
                    "/subscriptions/" + sub,
                    "--disable-scope-strict-match",
                    "true",
                    "--subscription",
                    sub,
                ]
            )
            observations[sub] = {
                "quotas": quotas,
                "policy_assignments": [
                    {
                        "id": entry["id"],
                        "definition_id": entry.get("properties", entry).get("policyDefinitionId"),
                        "enforcement_mode": entry.get("properties", entry).get("enforcementMode"),
                    }
                    for entry in policies
                ],
            }
        self.evidence("quota-policy-preflight", observations)
        return observations

    def validate_fa_sku(self, group_id: str) -> None:
        request = {
            "name": "lfoval-y1-" + self.run_id,
            "type": "ServerFarm",
            "location": self.config["region"],
            "properties": {"needLinuxWorkers": True, "skuName": "Y1", "capacity": 1},
        }
        result = self.mutate(
            "validate existing Y1 capability",
            group_id,
            [
                "rest",
                "--method",
                "post",
                "--url",
                self.rest_url(group_id + "/providers/Microsoft.Web/validate", "2025-05-01"),
                "--body",
                json.dumps(request),
                "--subscription",
                group_id.split("/")[2],
            ],
        )
        status = result.get("status")
        self.evidence(
            "fa-sku-validation",
            {
                "sku": "Y1",
                "status": status,
                "scope": group_id,
                "creates_resources": False,
            },
        )
        if status != "Success" or result.get("error"):
            raise ValidationError("Existing Linux Y1 capability validation did not succeed")

    def preflight(self) -> None:
        self.context()
        if self.state["phase"] not in {"new", "preflight"}:
            raise ValidationError("Use down to reconcile an existing lab before another up")
        if not self.config["release_owner"] or self.config["release_owner"].startswith("SET_"):
            raise ValidationError("Name the executing release owner before cloud writes")
        version = self.az(["version"])
        if version["azure-cli"] != self.config["cli_version"]:
            raise ValidationError("Azure CLI version differs from the frozen configuration")
        if tuple(map(int, version["azure-cli"].split("."))) < (2, 85, 0):
            raise ValidationError("AFD routes require Azure CLI >= 2.85.0")
        extensions = {v["name"]: v["version"] for v in self.az(["extension", "list"])}
        if extensions != self.config["extensions"] or "cdn" not in extensions:
            raise ValidationError("Install and freeze the tested extensions before running")
        runtimes = self.az(
            [
                "webapp",
                "list-runtimes",
                "--os-type",
                "linux",
                "--subscription",
                self.sub_a,
            ]
        )
        runtime_configs = [item["config"] if isinstance(item, dict) else item for item in runtimes]
        if self.config["node_runtime"] not in runtime_configs:
            raise ValidationError("Configured Node runtime is unavailable")
        self.installer()
        for phase in (
            "baseline",
            "candidate",
            *(["recovery"] if "recovery" in self.config else []),
        ):
            self.artifact(phase, "initial_run")
            if self.config["mode"] == "fa":
                for task in TASKS:
                    self.artifact(phase, "zips", task)
        for key in ("datadog_api_key_env", "datadog_app_key_env"):
            if not os.environ.get(self.config[key]):
                raise ValidationError("Missing existing Datadog credential reference")
        self.datadog_search(
            {
                "filter": {
                    "from": "now-5m",
                    "to": "now",
                    "query": "lfo_preflight_" + self.run_id,
                },
                "page": {"limit": 1},
            }
        )
        self.evidence("datadog-preflight", {"logs_search_authorized": True})
        self.observe_constraints()
        inventories = {}
        for sub in self.config["subscriptions"]:
            inventories[sub] = {
                "resources": self.az(["resource", "list", "--subscription", sub]),
                "grants": self.az(
                    [
                        "role",
                        "assignment",
                        "list",
                        "--all",
                        "--include-inherited",
                        "--fill-principal-name",
                        "false",
                        "--fill-role-definition-name",
                        "false",
                        "--subscription",
                        sub,
                    ]
                ),
                "roles": self.az(["role", "definition", "list", "--subscription", sub]),
                "deployments": self.az(["deployment", "sub", "list", "--subscription", sub]),
            }
            for namespace in (
                "Microsoft.Web",
                "Microsoft.Cdn",
                "Microsoft.Network",
                "Microsoft.App",
                "Microsoft.Storage",
                "Microsoft.ManagedIdentity",
                "Microsoft.Resources",
            ):
                provider = self.az(
                    [
                        "provider",
                        "show",
                        "--namespace",
                        namespace,
                        "--subscription",
                        sub,
                    ]
                )
                if provider["registrationState"] != "Registered":
                    raise ValidationError(f"Provider {namespace} is not already registered")
            for resource in inventories[sub]["resources"]:
                if (resource.get("tags") or {}).get("lfo_validation_run") == self.run_id:
                    raise ValidationError("An existing source already matches this run's filter")
        for group in self.group_ids():
            if self.exists(group):
                raise ValidationError("Validation groups must be absent before this run")
        self.evidence(
            "preflight",
            {
                "versions": version,
                "extensions": extensions,
                "inventories": inventories,
                "installer_pin": PINS[self.config["mode"]],
                "source_subscription_count": len(self.config["subscriptions"]),
                "cross_subscription_live_coverage": len(self.config["subscriptions"]) == 2,
                "time": datetime.now(UTC).isoformat(),
            },
        )
        self.state["phase"] = "preflight"
        self.save()

    def create_group(self, sub: str, name: str) -> str:
        target = self.rg(sub, name)
        if target in self.state["groups"]:
            raise ValidationError("Use down before attempting to recreate a partially created lab")
        if self.exists(target):
            raise ValidationError("Refusing to adopt an existing resource group")
        self.state["groups"][target] = {"absent_before": True, "confirmed": False}
        self.save()
        result = self.mutate(
            "create fixture group",
            target,
            [
                "group",
                "create",
                "--subscription",
                sub,
                "--name",
                name,
                "--location",
                self.config["region"],
                "--tags",
                f"lfo_validation_run={self.run_id}",
            ],
        )
        if result["id"].lower() != target.lower():
            raise ValidationError("Created group ID differs from its recorded target")
        self.state["groups"][target]["confirmed"] = True
        self.save()
        return target

    def create(self, label: str, target: str, args: list[str], sub: str) -> dict[str, Any]:
        result = self.mutate(label, target, [*args, "--subscription", sub])
        if not isinstance(result, dict) or result.get("id", "").lower() != target.lower():
            raise ValidationError(f"Unexpected created resource ID for {label}")
        return result

    def tag(self, resource_id: str, include: bool) -> None:
        sub = resource_id.split("/")[2]
        self.mutate(
            "include source" if include else "exclude source",
            resource_id,
            [
                "tag",
                "update",
                "--subscription",
                sub,
                "--resource-id",
                resource_id,
                "--operation",
                "Merge" if include else "Delete",
                "--tags",
                f"lfo_validation_run={self.run_id}",
            ],
        )
        result = self.az(["resource", "show", "--ids", resource_id])
        if ((result.get("tags") or {}).get("lfo_validation_run") == self.run_id) != include:
            raise ValidationError("Source tag mutation was not observed")

    def fixtures(self) -> None:
        a_group, b_group = self.config["fixture_groups"]
        a_id = self.create_group(self.sub_a, a_group)
        b_id = self.create_group(self.sub_b, b_group)
        if self.config["mode"] == "fa":
            self.validate_fa_sku(b_id)
        name = f"lfoval{self.run_id}"
        plan_id = a_id + f"/providers/Microsoft.Web/serverfarms/{name}"
        self.create(
            "B1 origin plan",
            plan_id,
            [
                "appservice",
                "plan",
                "create",
                "--name",
                name,
                "--resource-group",
                a_group,
                "--location",
                self.config["region"],
                "--is-linux",
                "--sku",
                "B1",
            ],
            self.sub_a,
        )
        app_id = a_id + f"/providers/Microsoft.Web/sites/{name}"
        app = self.create(
            "regional origin",
            app_id,
            [
                "webapp",
                "create",
                "--name",
                name,
                "--resource-group",
                a_group,
                "--plan",
                name,
                "--runtime",
                self.config["node_runtime"],
                "--https-only",
                "true",
            ],
            self.sub_a,
        )
        self.tag(app_id, True)
        fixture_zip = self.root / "origin.zip"
        with zipfile.ZipFile(fixture_zip, "w") as archive:
            archive.write(
                Path(__file__).parent / "global_resource_fixtures/server.js",
                "server.js",
            )
        self.mutate(
            "origin startup",
            app_id,
            [
                "webapp",
                "config",
                "set",
                "--subscription",
                self.sub_a,
                "--resource-group",
                a_group,
                "--name",
                name,
                "--startup-file",
                "node server.js",
            ],
        )
        self.mutate(
            "deploy origin",
            app_id,
            [
                "webapp",
                "deploy",
                "--subscription",
                self.sub_a,
                "--resource-group",
                a_group,
                "--name",
                name,
                "--src-path",
                str(fixture_zip),
                "--type",
                "zip",
                "--track-status",
                "false",
            ],
        )
        self.mutate(
            "origin HTTP logging",
            app_id,
            [
                "webapp",
                "log",
                "config",
                "--subscription",
                self.sub_a,
                "--resource-group",
                a_group,
                "--name",
                name,
                "--web-server-logging",
                "filesystem",
            ],
        )
        host = app["defaultHostName"]
        self.state["sources"][app_id] = {
            "kind": "regional",
            "host": host,
            "subscription": self.sub_a,
        }
        self.save()
        self.wait(lambda: self.http(host, "/health"), self.config["deadlines"]["provision"])
        profile = name + "afd"
        profile_id = a_id + f"/providers/Microsoft.Cdn/profiles/{profile}"
        self.create(
            "AFD Standard",
            profile_id,
            [
                "afd",
                "profile",
                "create",
                "--profile-name",
                profile,
                "--resource-group",
                a_group,
                "--sku",
                "Standard_AzureFrontDoor",
            ],
            self.sub_a,
        )
        self.tag(profile_id, True)
        endpoint_id = profile_id + f"/afdEndpoints/{name}"
        endpoint = self.create(
            "AFD endpoint",
            endpoint_id,
            [
                "afd",
                "endpoint",
                "create",
                "--profile-name",
                profile,
                "--endpoint-name",
                name,
                "--resource-group",
                a_group,
                "--enabled-state",
                "Enabled",
            ],
            self.sub_a,
        )
        origin_group = profile_id + "/originGroups/origin"
        self.create(
            "AFD origin group",
            origin_group,
            [
                "afd",
                "origin-group",
                "create",
                "--profile-name",
                profile,
                "--origin-group-name",
                "origin",
                "--resource-group",
                a_group,
                "--probe-request-type",
                "GET",
                "--probe-protocol",
                "Https",
                "--probe-path",
                "/health",
                "--probe-interval-in-seconds",
                "30",
                "--sample-size",
                "4",
                "--successful-samples-required",
                "3",
                "--additional-latency-in-milliseconds",
                "50",
            ],
            self.sub_a,
        )
        self.create(
            "AFD origin",
            origin_group + "/origins/origin",
            [
                "afd",
                "origin",
                "create",
                "--profile-name",
                profile,
                "--origin-group-name",
                "origin",
                "--origin-name",
                "origin",
                "--resource-group",
                a_group,
                "--host-name",
                host,
                "--origin-host-header",
                host,
                "--https-port",
                "443",
                "--enabled-state",
                "Enabled",
                "--priority",
                "1",
                "--weight",
                "1000",
            ],
            self.sub_a,
        )
        self.create(
            "AFD route",
            endpoint_id + "/routes/default",
            [
                "afd",
                "route",
                "create",
                "--profile-name",
                profile,
                "--endpoint-name",
                name,
                "--route-name",
                "default",
                "--resource-group",
                a_group,
                "--origin-group",
                origin_group,
                "--supported-protocols",
                "Https",
                "--patterns-to-match",
                "/*",
                "--forwarding-protocol",
                "HttpsOnly",
                "--link-to-default-domain",
                "Enabled",
            ],
            self.sub_a,
        )
        self.state["sources"][profile_id] = {
            "kind": "afd",
            "host": endpoint["hostName"],
            "subscription": self.sub_a,
        }
        self.save()
        self.wait(
            lambda: self.http(endpoint["hostName"], "/health"),
            self.config["deadlines"]["provision"],
        )
        self.traffic_manager(self.sub_a, a_group, host, "a")
        self.traffic_manager(self.sub_b, b_group, host, "b")

    @staticmethod
    def http(host: str, path: str) -> bool:
        if not re.fullmatch(r"[a-zA-Z0-9.-]+", host):
            raise ValidationError("Invalid fixture host")
        try:
            with urllib.request.urlopen(f"https://{host}{path}", timeout=30) as response:
                return response.status == 200
        except (urllib.error.URLError, TimeoutError):
            return False

    def traffic_manager(self, sub: str, group: str, host: str, suffix: str) -> str:
        name = f"lfoval{self.run_id}{suffix}"
        endpoint_name = f"origin-{self.run_id}-{suffix}"
        resource_id = self.rg(sub, group) + f"/providers/Microsoft.Network/trafficManagerProfiles/{name}"
        self.create(
            "Traffic Manager",
            resource_id,
            [
                "network",
                "traffic-manager",
                "profile",
                "create",
                "--name",
                name,
                "--resource-group",
                group,
                "--routing-method",
                "Priority",
                "--unique-dns-name",
                name,
                "--protocol",
                "HTTPS",
                "--port",
                "443",
                "--path",
                "/health",
                "--interval",
                "30",
                "--timeout",
                "10",
                "--max-failures",
                "3",
            ],
            sub,
        )
        self.tag(resource_id, True)
        self.create(
            "Traffic Manager endpoint",
            resource_id + "/externalEndpoints/" + endpoint_name,
            [
                "network",
                "traffic-manager",
                "endpoint",
                "create",
                "--profile-name",
                name,
                "--resource-group",
                group,
                "--name",
                endpoint_name,
                "--type",
                "externalEndpoints",
                "--target",
                host,
                "--priority",
                "1",
                "--always-serve",
                "Disabled",
            ],
            sub,
        )
        self.state["sources"][resource_id] = {
            "kind": "tm",
            "subscription": sub,
            "group": group,
            "name": name,
            "endpoint_name": endpoint_name,
        }
        self.save()
        return resource_id

    @contextlib.contextmanager
    def parameters(self, values: dict[str, Any]) -> Iterator[str]:
        fd, name = tempfile.mkstemp(dir=self.root, prefix=".parameters-", suffix=".json")
        try:
            with os.fdopen(fd, "w") as handle:
                json.dump({"parameters": {k: {"value": v} for k, v in values.items()}}, handle)
            yield "@" + name
        finally:
            Path(name).unlink(missing_ok=True)

    def up(self) -> None:
        self.preflight()
        self.fixtures()
        # Record all template-created group targets before submitting the root deployment.
        for target in self.installer_group_ids():
            if self.exists(target):
                raise ValidationError("An installer target appeared after preflight")
            self.state["groups"][target] = {
                "absent_before": True,
                "confirmed": False,
                "installer": True,
            }
        self.save()
        self.install_baseline()
        self.state["phase"] = "baseline"
        self.save()

    @contextlib.contextmanager
    def storage_auth(self, subscription: str, group: str, account: str) -> Iterator[None]:
        # Operator key-read authority is separate from runtime roles. Secrets never
        # enter argv, the journal, or config. Existing CLI defaults are restored.
        target = self.rg(subscription, group) + "/providers/Microsoft.Storage/storageAccounts/" + account
        if target not in self._storage_keys:
            keys = self.az(
                [
                    "storage",
                    "account",
                    "keys",
                    "list",
                    "--subscription",
                    subscription,
                    "--resource-group",
                    group,
                    "--account-name",
                    account,
                ]
            )
            if not keys or not keys[0].get("value"):
                raise ValidationError("Operator cannot read the owned account's storage key")
            self._storage_keys[target] = keys[0]["value"]
        names = (
            "AZURE_STORAGE_KEY",
            "AZURE_STORAGE_CONNECTION_STRING",
            "AZURE_STORAGE_SAS_TOKEN",
            "AZURE_STORAGE_ACCOUNT",
            "AZURE_STORAGE_AUTH_MODE",
        )
        previous = {name: os.environ.get(name) for name in names}
        try:
            for name in names:
                os.environ.pop(name, None)
            os.environ["AZURE_STORAGE_KEY"] = self._storage_keys[target]
            yield
        finally:
            for name, value in previous.items():
                if value is None:
                    os.environ.pop(name, None)
                else:
                    os.environ[name] = value

    def stage_script(self, phase: str) -> tuple[str, str]:
        group = self.config["fixture_groups"][0]
        account = f"lfostg{self.run_id}"
        resource_id = self.rg(self.sub_a, group) + f"/providers/Microsoft.Storage/storageAccounts/{account}"
        if "staging_account" not in self.state:
            self.create(
                "private script account",
                resource_id,
                [
                    "storage",
                    "account",
                    "create",
                    "--resource-group",
                    group,
                    "--name",
                    account,
                    "--location",
                    self.config["region"],
                    "--sku",
                    "Standard_LRS",
                    "--kind",
                    "StorageV2",
                    "--allow-blob-public-access",
                    "false",
                    "--https-only",
                    "true",
                    "--min-tls-version",
                    "TLS1_2",
                ],
                self.sub_a,
            )
            self.state["staging_account"] = resource_id
            self.save()
            with self.storage_auth(self.sub_a, group, account):
                self.mutate(
                    "private script container",
                    resource_id + "/blobServices/default/containers/lfo",
                    [
                        "storage",
                        "container",
                        "create",
                        "--subscription",
                        self.sub_a,
                        "--account-name",
                        account,
                        "--name",
                        "lfo",
                        "--auth-mode",
                        "key",
                        "--public-access",
                        "off",
                    ],
                )
        original_script = self.artifact(phase, "initial_run")
        script = self.root / (phase + "-initial_run.sh")
        prefix = (
            "#!/usr/bin/env bash\nset -euo pipefail\n"
            + "echo LFO_VALIDATION_INPUT_SHA256="
            + file_digest(original_script)
            + "\n"
            + 'read -r wrapper_hash _ < <(sha256sum "${BASH_SOURCE[0]}")\n'
            + 'printf "LFO_VALIDATION_WRAPPER_SHA256=%s\\n" "$wrapper_hash"\n'
        )
        script.write_bytes(prefix.encode() + original_script.read_bytes())
        script.chmod(0o600)
        with self.storage_auth(self.sub_a, group, account):
            self.mutate(
                f"stage {phase} script {file_digest(script)}",
                resource_id,
                [
                    "storage",
                    "blob",
                    "upload",
                    "--subscription",
                    self.sub_a,
                    "--account-name",
                    account,
                    "--auth-mode",
                    "key",
                    "--container-name",
                    "lfo",
                    "--name",
                    "initial_run.sh",
                    "--file",
                    str(script),
                    "--overwrite",
                    "true",
                ],
            )
            # Blob-scoped read SAS uses existing operator authority, never runtime grants.
            expiry = datetime.fromtimestamp(time.time() + self.config["deadlines"]["provision"] + 600, UTC).strftime(
                "%Y-%m-%dT%H:%MZ"
            )
            sas = self.mutate(
                "bounded script read SAS",
                resource_id,
                [
                    "storage",
                    "blob",
                    "generate-sas",
                    "--subscription",
                    self.sub_a,
                    "--account-name",
                    account,
                    "--auth-mode",
                    "key",
                    "--container-name",
                    "lfo",
                    "--name",
                    "initial_run.sh",
                    "--permissions",
                    "r",
                    "--https-only",
                    "--expiry",
                    expiry,
                ],
            )
        self.evidence(
            f"script-{phase}",
            {
                "sha256": file_digest(script),
                "input_sha256": file_digest(original_script),
                "expiry": expiry,
                "account_id": resource_id,
            },
        )
        return (
            f"https://{account}.blob.{self.cloud['suffixes']['storageEndpoint']}",
            sas,
        )

    def install_baseline(self) -> None:
        url, sas = self.stage_script("baseline")
        values = {
            "monitoredSubscriptions": json.dumps(self.config["subscriptions"]),
            "controlPlaneLocation": self.config["region"],
            "controlPlaneSubscriptionId": self.sub_b,
            "controlPlaneResourceGroupName": self.config["control_plane_group"],
            "datadogApiKey": os.environ[self.config["datadog_api_key_env"]],
            "datadogSite": self.config["datadog_site"],
            "datadogTelemetry": True,
            "logLevel": "INFO",
            "resourceTagFilters": f"lfo_validation_run:{self.run_id}",
            "storageAccountUrl": url,
            "storageAccountSas": sas,
        }
        if "bootstrap_registry" in self.config:
            values["imageRegistry"] = self.config["bootstrap_registry"]
        name = "lfoval-" + self.run_id
        deployment_id = f"/providers/Microsoft.Management/managementGroups/{self.config['management_group']}/providers/Microsoft.Resources/deployments/{name}"
        self.state["root_deployment"] = deployment_id
        self.save()
        with self.parameters(values) as parameters:
            self.mutate(
                "install pinned baseline",
                deployment_id,
                [
                    "deployment",
                    "mg",
                    "create",
                    "--management-group-id",
                    self.config["management_group"],
                    "--location",
                    self.config["region"],
                    "--name",
                    name,
                    "--template-file",
                    str(self.installer() / "azuredeploy.bicep"),
                    "--parameters",
                    parameters,
                    "--no-wait",
                ],
            )
        self.wait(
            lambda: self.bootstrap_deployment_succeeded(deployment_id, "baseline"),
            self.config["deadlines"]["provision"],
        )
        self.deployment_tree(deployment_id)
        for target, record in self.state["groups"].items():
            if record.get("installer"):
                record["confirmed"] = target.lower() in {v.lower() for v in self.state.get("deployment_targets", [])}
                if not record["confirmed"]:
                    raise ValidationError("Installer group lacks deployment-operation provenance")
        self.save()
        self.discover_tasks()
        self.capture_initial_script("baseline")
        deployer_id = self.state["tasks"]["deployer_task"]

        def deployer_finished() -> bool:
            self.observe_bootstrap_progress("baseline")
            executions = self.job_executions(deployer_id)
            return bool(executions) and all(e["properties"]["status"] in TERMINAL for e in executions)

        self.wait(deployer_finished, self.config["deadlines"]["provision"])
        self.evidence("bootstrap-deployer-executions", self.job_executions(deployer_id))
        self.pause()
        self.capture_grants("baseline")
        self.capture_bootstrap_artifacts("baseline")
        self.stage_tasks("baseline")
        self.resume_periodic()

    def deployment_succeeded(self, deployment_id: str) -> bool:
        result = self.az(
            [
                "rest",
                "--method",
                "get",
                "--url",
                self.rest_url(deployment_id, "2022-09-01"),
            ]
        )
        status = result["properties"]["provisioningState"]
        self.evidence(
            "deployment-status-" + digest(deployment_id)[:12],
            {"id": deployment_id, "status": status},
        )
        if status in TERMINAL and status != "Succeeded":
            raise ValidationError("Owned ARM deployment terminated without success: " + status)
        return status == "Succeeded"

    def capture_initial_script(self, phase: str) -> None:
        script_id = (
            self.rg(self.sub_b, self.config["control_plane_group"])
            + "/providers/Microsoft.Resources/deploymentScripts/initialRun"
        )
        detail = self.az(["resource", "show", "--ids", script_id])
        identities = (detail.get("identity") or {}).get("userAssignedIdentities", {})
        expected = (
            self.rg(self.sub_b, self.config["control_plane_group"])
            + "/providers/Microsoft.ManagedIdentity/userAssignedIdentities/initialRunIdentity"
            + self.state["control_plane_id"]
        )
        if {key.lower() for key in identities} != {expected.lower()}:
            raise ValidationError("Initial-run identity differs from the pinned installer")
        logs = self.az(
            [
                "deployment-scripts",
                "show-log",
                "--subscription",
                self.sub_b,
                "--resource-group",
                self.config["control_plane_group"],
                "--name",
                "initialRun",
            ]
        )
        payload = json.dumps(logs)
        expected_hash = self.state["evidence"]["script-" + phase]["sha256"]
        if "LFO_VALIDATION_WRAPPER_SHA256=" + expected_hash not in payload:
            raise ValidationError("Cannot prove the downloaded initial-run script digest")
        self.evidence(
            "initial-script-" + phase,
            {
                "id": script_id,
                "identity": expected,
                "executed_sha256": expected_hash,
                "status": detail["properties"]["provisioningState"],
            },
        )

    def capture_bootstrap_artifacts(self, phase: str) -> None:
        if not self.state.get("paused"):
            raise ValidationError("Bootstrap observation requires paused writers and updater")
        self.wait_for_quiescence()
        self.evidence("bootstrap-artifacts-" + phase, {"observation_complete": False})
        task_id = self.state["tasks"]["deployer_task"]
        expected_id = (
            self.rg(self.sub_b, self.config["control_plane_group"])
            + "/providers/Microsoft.App/jobs/deployer-task-"
            + self.state["control_plane_id"]
        )
        if task_id.lower() != expected_id.lower():
            raise ValidationError("Bootstrap updater is outside its expected owned identity")
        job = self.az(["resource", "show", "--ids", task_id])
        principals = {key.lower(): value for key, value in self.state["runtime_principals"].items()}
        principal = (job.get("identity") or {}).get("principalId")
        if (
            job.get("id", "").lower() != task_id.lower()
            or not isinstance(principal, str)
            or principal.lower() != str(principals.get(task_id.lower(), "")).lower()
        ):
            raise ValidationError("Bootstrap updater managed identity changed")
        containers = job.get("properties", {}).get("template", {}).get("containers", [])
        if len(containers) != 1:
            raise ValidationError("Bootstrap updater has an unexpected container inventory")
        image = self.config.get("bootstrap_registry", DEFAULT_BOOTSTRAP_REGISTRY) + (
            "/deployer:latest" if self.config["mode"] == "fa" else "/deployer-caj:latest"
        )
        if containers[0].get("image") != image:
            raise ValidationError("Bootstrap updater image differs from the pinned installer input")
        artifact_store = (
            "https://"
            + self.state["staging_account"].rsplit("/", 1)[1]
            + ".blob."
            + self.cloud["suffixes"]["storageEndpoint"]
        )
        stores = [item for item in containers[0].get("env", []) if item.get("name") == "STORAGE_ACCOUNT_URL"]
        if len(stores) != 1 or stores[0].get("value") != artifact_store:
            raise ValidationError("Bootstrap updater artifact store differs from its private staging account")
        initial = self.state["evidence"]["initial-script-" + phase]
        if initial["status"] != "Succeeded":
            raise ValidationError("Bootstrap initial script did not succeed")
        identity = self.az(["resource", "show", "--ids", initial["identity"]])
        initial_principal = identity.get("properties", {}).get("principalId")
        if (
            identity.get("id", "").lower() != initial["identity"].lower()
            or not isinstance(initial_principal, str)
            or initial_principal.lower() != str(principals.get(initial["identity"].lower(), "")).lower()
        ):
            raise ValidationError("Bootstrap initial-run managed identity changed")
        executions = self.job_executions(task_id)
        if (
            not executions
            or any(
                not isinstance(item.get("name"), str)
                or not item["name"].lower().startswith(task_id.rsplit("/", 1)[1].lower() + "-")
                or item.get("properties", {}).get("status") not in TERMINAL
                for item in executions
            )
            or len({item["name"] for item in executions}) != len(executions)
        ):
            raise ValidationError("Bootstrap updater execution inventory is absent or active")
        if phase == "candidate":
            replay_names = {item["name"] for item in self.state["evidence"].get("fresh-deployer-execution", [])}
            selected = [item for item in executions if item["name"] in replay_names]
            if not replay_names or len(selected) != len(replay_names):
                raise ValidationError("Fresh bootstrap execution no longer matches the observed updater inventory")
            executions = selected
        self.evidence(
            "bootstrap-artifacts-" + phase,
            {
                "observation_complete": True,
                "observed_at": datetime.now(UTC).isoformat(),
                "updater_id": task_id,
                "updater_principal_id": principal,
                "requested_image": image,
                "artifact_store": artifact_store,
                "initial_script": initial,
                "initial_principal_id": initial_principal,
                "executions": [
                    {
                        "name": item["name"],
                        **{key: item["properties"].get(key) for key in ("status", "startTime", "endTime")},
                    }
                    for item in executions
                ],
                "runtime_pull_digest_proven": False,
                "updater_failure_cause": "unproved; terminal status alone does not establish an artifact-read 403",
                "scope": "actual bootstrap configuration and identities; not a successful updater or native candidate-distribution claim",
            },
        )
        self.capture_bootstrap_console(phase, job, executions)

    def observe_bootstrap_progress(self, phase: str) -> None:
        """Read live bootstrap output while ARM continues its asynchronous deployment."""
        group = self.rg(self.sub_b, self.config["control_plane_group"])
        ownership = self.state["groups"].get(group, {})
        if (
            not self.state.get("root_deployment")
            or not ownership.get("absent_before")
            or not ownership.get("installer")
        ):
            return
        key = "bootstrap-live-console-" + phase
        try:
            job_id = self.state.get("tasks", {}).get("deployer_task")
            if not job_id:
                if not self.exists(group):
                    return
                jobs = self.az(
                    [
                        "resource",
                        "list",
                        "--subscription",
                        self.sub_b,
                        "--resource-group",
                        self.config["control_plane_group"],
                        "--resource-type",
                        "Microsoft.App/jobs",
                    ]
                )
                matches = [
                    job["id"] for job in jobs if re.fullmatch(r"deployer-task-[a-f0-9]{12}", job.get("name", ""))
                ]
                if not matches:
                    return
                if len(matches) != 1:
                    raise ValidationError("Bootstrap job discovery is ambiguous")
                job_id = matches[0]
            if not re.fullmatch(
                re.escape(group) + r"/providers/Microsoft.App/jobs/deployer-task-[a-f0-9]{12}", job_id, re.I
            ):
                raise ValidationError("Live bootstrap observer requires the expected owned job scope")
            prior = (
                set(self.state.get("fresh_reset", {}).get("prior_deployer_executions", []))
                if phase == "candidate"
                else set()
            )
            executions = [
                item
                for item in self.job_executions(job_id)
                if item["name"] not in prior and item["properties"]["status"] not in TERMINAL
            ]
            if not executions:
                return
            if any(
                not isinstance(item.get("name"), str)
                or not re.fullmatch(r"[a-z0-9-]+", item["name"])
                or not item["name"].startswith(job_id.rsplit("/", 1)[1] + "-")
                for item in executions
            ):
                raise ValidationError("Live bootstrap execution differs from its owned job")
            job = self.az(["resource", "show", "--ids", job_id])
            containers = job.get("properties", {}).get("template", {}).get("containers", [])
            image = self.config.get("bootstrap_registry", DEFAULT_BOOTSTRAP_REGISTRY) + (
                "/deployer:latest" if self.config["mode"] == "fa" else "/deployer-caj:latest"
            )
            store = (
                "https://"
                + self.state["staging_account"].rsplit("/", 1)[1]
                + ".blob."
                + self.cloud["suffixes"]["storageEndpoint"]
            )
            principal = (job.get("identity") or {}).get("principalId")
            if (
                job.get("id", "").lower() != job_id.lower()
                or len(containers) != 1
                or containers[0].get("image") != image
            ):
                raise ValidationError("Live bootstrap image or job scope differs from the installer")
            stores = [
                item.get("value") for item in containers[0].get("env", []) if item.get("name") == "STORAGE_ACCOUNT_URL"
            ]
            if stores != [store] or not isinstance(principal, str) or not principal:
                raise ValidationError("Live bootstrap store or identity differs from its private installation")
            scope = {
                "job_id": job_id.lower(),
                "requested_image": image,
                "artifact_store": store,
                "updater_principal_id": principal.lower(),
                "config_digest": self.state["config_digest"],
                "run_id": self.run_id,
                "collector_sha256": HARNESS_SHA256,
            }
            previous = self.state["evidence"].get(key, {})
            if previous.get("samples") and any(previous.get(field) != value for field, value in scope.items()):
                raise ValidationError("Bootstrap scope changed between live observations")
            observed = self.read_bootstrap_console(job, executions, store, follow=True)
            samples = {(item["execution"], item["replica"]): item for item in previous.get("samples", [])}
            for sample in observed["samples"]:
                if not sample["error_codes"] and not sample["manifest_frame_observed"]:
                    continue
                sample_key = (sample["execution"], sample["replica"])
                old = samples.get(sample_key)
                if old:
                    sample["error_codes"] = sorted(set(old["error_codes"]) | set(sample["error_codes"]))
                    sample["manifest_frame_observed"] |= old["manifest_frame_observed"]
                    sample["manifest_permission_denial_witness"] |= old["manifest_permission_denial_witness"]
                    sample["capture_sha256_chain"] = digest(
                        [old.get("capture_sha256_chain", old["sha256"]), sample["sha256"]]
                    )
                samples[sample_key] = sample
            self.evidence(
                key,
                {
                    **scope,
                    "observed_at": datetime.now(UTC).isoformat(),
                    "available": False,
                    "artifact_permission_denial_observed": False,
                    "samples": list(samples.values()),
                    "latest_read_reason": observed.get("reason"),
                    "scope": "live read samples only; final execution and identity binding required before acceptance",
                },
            )
        except CLIError as exc:
            self.evidence("bootstrap-live-read-error-" + phase, {"reason": "operator_cli_" + exc.category})

    def bootstrap_deployment_succeeded(self, deployment_id: str, phase: str) -> bool:
        complete = self.deployment_succeeded(deployment_id)
        self.observe_bootstrap_progress(phase)
        return complete

    def capture_bootstrap_console(self, phase: str, job: dict[str, Any], executions: list[dict[str, Any]]) -> None:
        key = "bootstrap-console-" + phase
        self.evidence(key, {"available": False, "artifact_permission_denial_observed": False})
        live = self.state["evidence"].get("bootstrap-live-console-" + phase, {})
        artifacts = self.state["evidence"]["bootstrap-artifacts-" + phase]
        expected_scope = {
            "job_id": job["id"].lower(),
            "requested_image": artifacts["requested_image"],
            "artifact_store": artifacts["artifact_store"],
            "updater_principal_id": artifacts["updater_principal_id"].lower(),
            "config_digest": self.state["config_digest"],
            "run_id": self.run_id,
            "collector_sha256": HARNESS_SHA256,
        }
        execution_map = {item["name"]: item for item in executions}
        samples = live.get("samples", [])
        sampled_executions = {sample["execution"] for sample in samples}
        recorded_replicas = {}
        for item in executions:
            details = item["properties"].get("detailedStatus")
            replicas = details.get("replicas") if isinstance(details, dict) else None
            recorded_replicas[item["name"]] = (
                {
                    replica["name"]
                    for replica in replicas
                    if isinstance(replica, dict) and isinstance(replica.get("name"), str)
                }
                if isinstance(replicas, list)
                else set()
            )
        if (
            samples
            and all(live.get(field) == value for field, value in expected_scope.items())
            and sampled_executions <= set(execution_map)
            and all(sample["replica"].startswith(sample["execution"] + "-") for sample in samples)
            and all(
                not recorded_replicas[sample["execution"]]
                or sample["replica"] in recorded_replicas[sample["execution"]]
                for sample in samples
            )
            and all(item["properties"]["status"] in TERMINAL for item in executions)
        ):
            proof = json.loads(json.dumps(live))
            missing = [item for item in executions if item["name"] not in sampled_executions]
            if missing:
                additional = self.read_bootstrap_console(job, missing, artifacts["artifact_store"])
                if additional.get("available") is not True:
                    self.evidence(key, additional)
                    return
                proof["samples"].extend(additional["samples"])
                proof["completion_read_sha256"] = digest(additional)
                if {sample["execution"] for sample in proof["samples"]} != set(execution_map):
                    proof.update(
                        available=False,
                        artifact_permission_denial_observed=False,
                        reason="incomplete_final_execution_coverage",
                    )
                    self.evidence(key, proof)
                    return
            for sample in proof["samples"]:
                sample["captured_execution_status"] = sample["execution_status"]
                sample["execution_status"] = execution_map[sample["execution"]]["properties"]["status"]
            proof.update(
                available=True,
                terminal_status_observed_at=datetime.now(UTC).isoformat(),
                scope="live log samples bound to the final bootstrap identity and execution; no sole-cause or successful-deployer claim",
            )
            proof["artifact_permission_denial_observed"] = bool(
                all(
                    sample["manifest_frame_observed"]
                    and sample["manifest_permission_denial_witness"]
                    and sample["error_codes"] == ["AuthorizationPermissionMismatch"]
                    and sample["execution_status"] == "Failed"
                    for sample in proof["samples"]
                )
            )
        else:
            proof = self.read_bootstrap_console(job, executions, artifacts["artifact_store"])
        self.evidence(key, proof)

    def read_bootstrap_console(
        self, job: dict[str, Any], executions: list[dict[str, Any]], artifact_store: str, *, follow: bool = False
    ) -> dict[str, Any]:
        proof: dict[str, Any] = {
            "available": False,
            "observed_at": datetime.now(UTC).isoformat(),
            "job_id": job["id"],
            "artifact_store": artifact_store,
            "artifact_permission_denial_observed": False,
            "samples": [],
            "scope": "operator read of bootstrap console; no raw messages, auth tokens or runtime permission changes",
        }

        def unavailable(reason: str) -> dict[str, Any]:
            proof["reason"] = reason
            return proof

        advertised = job["properties"].get("eventStreamEndpoint")
        if not isinstance(advertised, str):
            return unavailable("unavailable_event_endpoint")
        endpoint = urllib.parse.urlsplit(advertised)
        hostname = endpoint.hostname or ""
        if (
            self.config["cloud"] != "AzureCloud"
            or endpoint.scheme != "https"
            or not hostname.endswith(".azurecontainerapps.dev")
            or endpoint.netloc.lower() not in {hostname, hostname + ":443"}
            or endpoint.query
            or endpoint.fragment
        ):
            return unavailable("unavailable_or_untrusted_event_endpoint")
        container = job["properties"]["template"]["containers"][0].get("name", "")
        if not isinstance(container, str) or not re.fullmatch(r"[a-z0-9-]+", container):
            return unavailable("unavailable_container_identity")
        base = endpoint.scheme + "://" + endpoint.netloc
        api_version = "2023-11-02-preview"
        source = "deployer_task.py" if self.config["mode"] == "fa" else "container_app_jobs_deployer_task.py"
        try:
            authorization = self.az(
                [
                    "rest",
                    "--method",
                    "post",
                    "--url",
                    self.rest_url(job["id"] + "/getAuthToken", api_version),
                    "--subscription",
                    self.sub_b,
                ]
            )
            auth_properties = authorization.get("properties") if isinstance(authorization, dict) else None
            token = auth_properties.get("token") if isinstance(auth_properties, dict) else None
            if not isinstance(token, str) or not token:
                return unavailable("unavailable_log_authorization")
            for execution in executions:
                replica_page = self.az(
                    [
                        "rest",
                        "--method",
                        "get",
                        "--url",
                        self.rest_url(job["id"] + "/executions/" + execution["name"] + "/replicas", api_version),
                        "--subscription",
                        self.sub_b,
                    ]
                )
                if not isinstance(replica_page, dict):
                    return unavailable("unavailable_replica_inventory")
                replicas = replica_page.get("value")
                if not isinstance(replicas, list) or replica_page.get("nextLink"):
                    return unavailable("unavailable_or_incomplete_replica_inventory")
                if not replicas:
                    details = execution["properties"].get("detailedStatus")
                    replicas = details.get("replicas", []) if isinstance(details, dict) else []
                    if not isinstance(replicas, list) or not replicas:
                        return unavailable("unavailable_or_incomplete_replica_inventory")
                for replica in replicas:
                    name = replica.get("name") if isinstance(replica, dict) else None
                    if (
                        not isinstance(name, str)
                        or not re.fullmatch(r"[a-z0-9-]+", name)
                        or not name.startswith(execution["name"] + "-")
                    ):
                        return unavailable("unavailable_replica_identity")
                    path = (
                        "/subscriptions/"
                        + self.sub_b
                        + "/resourceGroups/"
                        + self.config["control_plane_group"]
                        + "/jobs/"
                        + job["id"].rsplit("/", 1)[1]
                        + "/executions/"
                        + execution["name"]
                        + "/replicas/"
                        + name
                        + "/containers/"
                        + container
                        + "/logstream"
                    )
                    request = urllib.request.Request(
                        base
                        + path
                        + "?"
                        + urllib.parse.urlencode({"follow": str(follow).lower(), "output": "json", "tailLines": 300}),
                    )
                    request.add_unredirected_header("Authorization", "Bearer " + token)
                    payload = bytearray()
                    records = 0
                    module_seen = False
                    manifest_method_seen = False
                    codes_seen: set[str] = set()
                    capture_deadline = time.monotonic() + 30
                    cutoff = "eof"
                    with urllib.request.urlopen(request, timeout=30) as response:
                        while True:
                            if time.monotonic() >= capture_deadline:
                                cutoff = "deadline"
                                break
                            try:
                                line = response.readline(1048577 - len(payload))
                            except TimeoutError:
                                cutoff = "idle_timeout"
                                break
                            if not line:
                                break
                            payload.extend(line)
                            if len(payload) > 1048576:
                                return unavailable("log_capture_exceeded_bound")
                            if not line.strip():
                                continue
                            record = json.loads(line.decode())
                            if not isinstance(record, dict) or not isinstance(record.get("Log"), str):
                                return unavailable("unavailable_structured_console_records")
                            records += 1
                            text = record["Log"]
                            module_seen |= "/tasks/" + source in text
                            manifest_method_seen |= "in get_public_manifests" in text
                            codes_seen.update(
                                re.findall(
                                    r"\b(?:AuthorizationPermissionMismatch|AuthorizationFailure|AuthorizationFailed|AuthenticationFailed|KeyBasedAuthenticationNotPermitted)\b",
                                    text,
                                )
                            )
                            if follow and module_seen and manifest_method_seen and codes_seen:
                                cutoff = "manifest_error_marker"
                                break
                    if not records:
                        return unavailable("unavailable_structured_console_records")
                    proof["samples"].append(
                        {
                            "execution": execution["name"],
                            "replica": name,
                            "records": records,
                            "sha256": hashlib.sha256(payload).hexdigest(),
                            "error_codes": sorted(codes_seen),
                            "manifest_frame_observed": module_seen and manifest_method_seen,
                            "manifest_permission_denial_witness": module_seen
                            and manifest_method_seen
                            and codes_seen == {"AuthorizationPermissionMismatch"},
                            "capture_cutoff": cutoff,
                            "execution_status": execution["properties"]["status"],
                        }
                    )
        except CLIError as exc:
            return unavailable("operator_cli_" + exc.category)
        except urllib.error.HTTPError as exc:
            exc.close()
            return unavailable("operator_log_http_" + str(exc.code))
        except (OSError, ValueError):
            return unavailable("operator_log_read_or_format_failed")
        proof["available"] = True
        proof["artifact_permission_denial_observed"] = bool(
            proof["samples"]
            and all(
                item["manifest_frame_observed"]
                and item["error_codes"] == ["AuthorizationPermissionMismatch"]
                and item["execution_status"] == "Failed"
                for item in proof["samples"]
            )
        )
        return proof

    def discover_tasks(self) -> None:
        group = self.config["control_plane_group"]
        observed = {}

        def ready() -> bool:
            try:
                inventory = read_inventory()
            except CLIError as exc:
                if exc.category != "not-found":
                    raise
                return False
            if inventory is None:
                return False
            observed.update(inventory)
            return True

        def read_inventory() -> dict[str, Any] | None:
            resources = self.az(
                [
                    "resource",
                    "list",
                    "--subscription",
                    self.sub_b,
                    "--resource-group",
                    group,
                ]
            )
            tasks = {}
            for task in (*TASKS, "deployer_task"):
                prefix = (
                    "diag-settings-task-"
                    if task == "diagnostic_settings_task" and self.config["mode"] == "caj"
                    else task.replace("_", "-") + "-"
                )
                matches = [r for r in resources if r["name"].startswith(prefix)]
                if not matches:
                    return None
                if len(matches) != 1:
                    raise ValidationError(f"Expected one installed {task}")
                tasks[task] = matches[0]["id"]
            control_plane_id = tasks["resources_task"].rsplit("-", 1)[-1]
            if not re.fullmatch(r"[a-f0-9]{12}", control_plane_id):
                raise ValidationError("Unexpected installed control-plane ID")
            initial_identity = (
                self.rg(self.sub_b, group)
                + "/providers/Microsoft.ManagedIdentity/userAssignedIdentities/initialRunIdentity"
                + control_plane_id
            )
            principals = {}
            for resource in resources:
                if resource["type"].lower() in {
                    "microsoft.containerinstance/containergroups",
                    "microsoft.resources/deploymentscripts",
                }:
                    continue
                if (
                    resource.get("identity")
                    or resource["type"].lower() == "microsoft.managedidentity/userassignedidentities"
                    or resource["name"].startswith(
                        (
                            "resources-task-",
                            "scaling-task-",
                            "diagnostic-settings-task-",
                            "diag-settings-task-",
                            "deployer-task-",
                        )
                    )
                ):
                    detail = self.az(["resource", "show", "--ids", resource["id"]])
                    principal = (detail.get("identity") or {}).get("principalId") or detail.get("properties", {}).get(
                        "principalId"
                    )
                    if isinstance(principal, str) and principal:
                        principals[resource["id"]] = principal
            required = {value.lower() for value in tasks.values()} | {initial_identity.lower()}
            if not required.issubset({key.lower() for key in principals}):
                return None
            storage = [
                r
                for r in resources
                if r["type"].lower() == "microsoft.storage/storageaccounts" and r["name"].startswith("lfostorage")
            ]
            if not storage:
                return None
            if len(storage) != 1:
                raise ValidationError("Cannot identify control-plane storage")
            return {
                "runtime_principals": principals,
                "tasks": tasks,
                "control_plane_id": control_plane_id,
                "setting_name": "datadog_log_forwarding_" + control_plane_id,
                "cache_account": storage[0]["name"],
            }

        self.wait(ready, self.config["deadlines"]["command"])
        self.state.update(observed)
        self.save()

    def job_executions(self, job_id: str) -> list[dict[str, Any]]:
        return self.az(
            [
                "containerapp",
                "job",
                "execution",
                "list",
                "--subscription",
                job_id.split("/")[2],
                "--resource-group",
                self.config["control_plane_group"],
                "--name",
                job_id.split("/")[-1],
            ]
        )

    @contextlib.contextmanager
    def function_host(self, task: str) -> Iterator[Callable[[str, str], Any]]:
        if self.config["mode"] != "fa" or task not in TASKS:
            raise ValidationError("Function host access requires an owned periodic Function App")
        task_id = self.state["tasks"][task]
        app = self.az(["functionapp", "show", "--ids", task_id])
        hostname = app["defaultHostName"]
        if hostname.lower() != task_id.rsplit("/", 1)[-1].lower() + ".azurewebsites.net":
            raise ValidationError("Function host differs from the owned app")
        keys = self.az(
            [
                "functionapp",
                "keys",
                "list",
                "--name",
                task_id.rsplit("/", 1)[-1],
                "--resource-group",
                self.config["control_plane_group"],
                "--subscription",
                self.sub_b,
            ]
        )
        if not isinstance(keys.get("masterKey"), str) or not keys["masterKey"]:
            raise ValidationError("Existing operator cannot read the Function host key")
        fd, name = tempfile.mkstemp(dir=self.root, prefix=".parameters-host-", suffix=".json")
        try:
            with os.fdopen(fd, "w") as handle:
                json.dump({"x-functions-key": keys["masterKey"]}, handle)

            def request(method: str, path: str) -> Any:
                if (method, path) not in {
                    ("post", "/admin/host/drain"),
                    ("get", "/admin/host/drain/status"),
                    ("get", "/admin/host/status"),
                }:
                    raise ValidationError("Unsupported Function host operation")
                args = [
                    "rest",
                    "--method",
                    method,
                    "--url",
                    "https://" + hostname + path,
                    "--headers",
                    "@" + name,
                    "--skip-authorization-header",
                    "--subscription",
                    self.sub_b,
                ]
                return self.az(args) if method == "get" else self.mutate("drain Function App " + task, task_id, args)

            yield request
        finally:
            Path(name).unlink(missing_ok=True)

    def drain_function(self, task: str) -> None:
        with self.function_host(task) as request:
            request("post", "/admin/host/drain")
            observed = {}

            def drained() -> bool:
                nonlocal observed
                observed = request("get", "/admin/host/drain/status")
                return (
                    observed.get("state") == "Completed"
                    and observed.get("outstandingInvocations") == 0
                    and observed.get("outstandingRetries") == 0
                )

            self.wait(drained, self.config["deadlines"]["provision"])
            self.evidence(
                "drained-" + digest(task + datetime.now(UTC).isoformat())[:12],
                {
                    "task": task,
                    "state": "Completed",
                    "outstanding_invocations": 0,
                    "outstanding_retries": 0,
                },
            )

    def known_environment_issue(self, task: str, message: str, details: str) -> dict[str, str] | None:
        if (
            task != "diagnostic_settings_task"
            or re.search(
                r"AuthorizationFailed|AuthorizationPermissionMismatch|AuthenticationFailed", message + details, re.I
            )
            or re.search(r"\(Forbidden\)|(?:HTTP|status(?:.?code)?)[\s:'\"=]+403\b", details, re.I)
        ):
            return None
        if (
            message.startswith("Error while sending event to Datadog:")
            and "This organization is not enabled for the v1 events API." in message
            and "Submit events with POST /api/v2/events instead." in message
        ):
            return {
                "kind": "datadog_notification_v1_api_disabled",
                "scope": "notification compatibility; log delivery still requires direct proof",
            }
        match = re.fullmatch(r"Failed to get diagnostic settings for resource (/[^\s]+)", message)
        if match is None or not re.search(
            r"(?:\((?:ResourceGroupNotFound|ResourceNotFound)\)|Code: (?:ResourceGroupNotFound|ResourceNotFound)\b)",
            details,
        ):
            return None
        source = match[1].lower()
        if not any(source.startswith("/subscriptions/" + sub.lower() + "/") for sub in self.config["subscriptions"]):
            return None
        if any(source.startswith(group.lower() + "/") for group in self.group_ids()):
            return None
        if any(source == known.lower() for known in self.state.get("sources", {})):
            return None
        resources = self.cache("resources.json")
        metadata = [
            entries[source]
            for regions in resources.values()
            for entries in regions.values()
            if isinstance(entries, dict) and source in entries
        ]
        if not metadata or any(not isinstance(item, dict) or item.get("include") is not False for item in metadata):
            return None
        if self.exists(source):
            return None
        return {
            "kind": "independently_absent_excluded_source",
            "resource_id": source,
            "absence_observed_at": datetime.now(UTC).isoformat(),
            "scope": "outside every owned fixture and LFO group",
        }

    def task_telemetry(self, task: str, since: str) -> list[dict[str, str]]:
        query = f"service:lfo @control_plane_id:{self.state['control_plane_id']} @task:{task}"
        payload: dict[str, Any] = {
            "filter": {"from": since, "to": "now", "query": query},
            "page": {"limit": 100},
        }
        records = []
        issues = []
        cursors = set()
        for _ in range(100):
            result = self.datadog_search(payload)
            for event in result["data"]:
                attributes = event.get("attributes", {})
                fields = attributes.get("attributes", {})
                execution_id = fields.get("execution_id")
                if not isinstance(execution_id, str) or not isinstance(event.get("id"), str):
                    continue
                emitted_at = fields.get("time", attributes.get("timestamp"))
                if not isinstance(emitted_at, str):
                    continue
                try:
                    emitted = datetime.fromisoformat(emitted_at.replace("Z", "+00:00"))
                    if emitted.tzinfo is None or emitted < datetime.fromisoformat(since):
                        continue
                except ValueError:
                    continue
                levels = {str(attributes.get("status", "")).lower(), str(fields.get("level", "")).lower()}
                failure = levels & {"error", "critical", "emergency", "alert"} or re.search(
                    r"AuthorizationFailed|AuthorizationPermissionMismatch|AuthenticationFailed|\(Forbidden\)|(?:HTTP|status(?:.?code)?)[\s:'\"=]+403\b",
                    str(attributes.get("message", "")) + str(fields.get("exc_info", "")),
                    re.I,
                )
                issue = None
                if failure:
                    issue = self.known_environment_issue(
                        task, str(attributes.get("message", "")), str(fields.get("exc_info", ""))
                    )
                if failure and issue is None:
                    raise ValidationError(
                        "Runtime task reported an error; task=" + task + ", execution=" + execution_id
                    )
                record = {
                    "event_id": event["id"],
                    "execution_id": execution_id,
                    "task": task,
                    "time": emitted_at,
                }
                if issue is not None:
                    record["environment_issue"] = issue["kind"]
                    issues.append(
                        {
                            **issue,
                            "event_id": event["id"],
                            "execution_id": execution_id,
                            "time": emitted_at,
                            "emitted_level": str(fields.get("level", "")),
                            "ingestion_status": str(attributes.get("status", "")),
                        }
                    )
                records.append(record)
            cursor = result.get("meta", {}).get("page", {}).get("after")
            if not cursor:
                if issues:
                    self.evidence(
                        "runtime-environment-issues-" + digest(task + since)[:12],
                        {"task": task, "since": since, "issues": issues},
                    )
                return records
            if cursor in cursors:
                raise ValidationError("Runtime telemetry pagination repeated a cursor")
            cursors.add(cursor)
            payload["page"]["cursor"] = cursor
        raise ValidationError("Runtime telemetry inventory did not complete")

    @staticmethod
    def bound_job_container(template: Any, image: str) -> str:
        if (
            not isinstance(template, dict)
            or template.get("initContainers") not in (None, [])
            or template.get("volumes") not in (None, [])
        ):
            raise ValidationError("Task artifact has an unexpected execution template")
        containers = template.get("containers")
        if not isinstance(containers, list) or len(containers) != 1 or not isinstance(containers[0], dict):
            raise ValidationError("Task artifact requires exactly one container")
        container = containers[0]
        name = container.get("name")
        if (
            container.get("image") != image
            or container.get("command")
            or container.get("args")
            or container.get("volumeMounts")
            or container.get("workingDir")
            or not isinstance(name, str)
            or not re.fullmatch(r"[a-z0-9-]+", name)
        ):
            raise ValidationError("Task runtime image or entrypoint differs from the staged artifact")
        return name

    def controlled_task_artifact(self, task: str, phase: str) -> dict[str, Any]:
        task_id = self.state["tasks"][task]
        control_plane_id = self.state.get("control_plane_id", "")
        if not re.fullmatch(r"[a-f0-9]{12}", control_plane_id):
            raise ValidationError("Controlled task requires the installed control-plane identity")
        prefix = (
            "diag-settings-task"
            if task == "diagnostic_settings_task" and self.config["mode"] == "caj"
            else task.replace("_", "-")
        )
        namespace = "Microsoft.App/jobs" if self.config["mode"] == "caj" else "Microsoft.Web/sites"
        expected = (
            self.rg(self.sub_b, self.config["control_plane_group"])
            + "/providers/"
            + namespace
            + "/"
            + prefix
            + "-"
            + control_plane_id
        )
        principals = {key.lower(): value for key, value in self.state.get("runtime_principals", {}).items()}
        principal = principals.get(expected.lower())
        if task_id.lower() != expected.lower() or not isinstance(principal, str) or not principal:
            raise ValidationError("Controlled task is outside its recorded installed identity")
        resource = self.az(["resource", "show", "--ids", task_id])
        identity = resource.get("identity") or {}
        if (
            resource.get("id", "").lower() != expected.lower()
            or str(identity.get("principalId", "")).lower() != principal.lower()
            or str(identity.get("type", "")).lower() != "systemassigned"
        ):
            raise ValidationError("Controlled task managed identity changed")
        artifact = {
            "task": task,
            "phase": phase,
            "source_revision": self.config[phase]["revision"],
            "id": expected.lower(),
            "principal_id": principal.lower(),
            "mode": self.config["mode"],
        }
        if self.config["mode"] == "caj":
            properties = resource.get("properties") or {}
            if (
                properties.get("configuration", {}).get("triggerType") != "Manual"
                or properties.get("provisioningState") != "Succeeded"
            ):
                raise ValidationError("Controlled task is not a ready paused job")
            image = self.config[phase]["images"][task]
            artifact.update(image=image, container_name=self.bound_job_container(properties.get("template"), image))
        elif resource.get("properties", {}).get("state") != "Stopped":
            raise ValidationError("Controlled Function App is not stopped")
        return artifact

    @classmethod
    def controlled_execution_artifact(cls, execution: dict[str, Any], artifact: dict[str, Any]) -> dict[str, Any]:
        name = execution.get("name")
        task_name = artifact["id"].rsplit("/", 1)[1]
        if not isinstance(name, str) or not re.fullmatch(r"[a-z0-9-]+", name) or not name.startswith(task_name + "-"):
            raise ValidationError("Controlled execution name differs from its task")
        expected_id = artifact["id"] + "/executions/" + name
        if str(execution.get("id", "")).lower() != expected_id.lower():
            raise ValidationError("Controlled execution is outside its expected task scope")
        properties = execution.get("properties") or {}
        if properties.get("status") != "Succeeded":
            raise ValidationError("Controlled execution has no successful terminal evidence")
        container = cls.bound_job_container(properties.get("template"), artifact["image"])
        if container != artifact["container_name"]:
            raise ValidationError("Controlled execution container differs from its staged task")
        return {
            "id": execution["id"],
            "name": name,
            "status": properties["status"],
            "image": artifact["image"],
            "container_name": container,
        }

    def run_task_once(self, task: str, label: str, *, phase: str) -> None:
        if task not in TASKS or not self.state.get("paused"):
            raise ValidationError("Controlled execution requires paused periodic writers and updater")
        if (
            phase not in {"baseline", "candidate", "recovery"}
            or phase not in self.config
            or self.state["evidence"].get("staged-" + phase, {}).get("artifacts") != self.config[phase]
        ):
            raise ValidationError("Controlled execution requires the intended phase's complete staging receipt")
        self.wait_for_quiescence()
        artifact = self.controlled_task_artifact(task, phase)
        installed_before = (
            self.verify_function_bytes(self.state["tasks"][task], task, self.artifact(phase, "zips", task))
            if self.config["mode"] == "fa"
            else None
        )
        if (
            installed_before is not None
            and installed_before["package_sha256"] != self.config[phase]["zips"][task]["sha256"]
        ):
            raise ValidationError("Controlled Function App package differs from the intended phase")
        task_id = self.state["tasks"][task]
        since = datetime.now(UTC).isoformat()
        execution_artifact: dict[str, Any] = {}
        self.state["paused"] = False
        self.save()
        if self.config["mode"] == "caj":
            result = self.mutate(
                "start controlled " + task,
                task_id,
                [
                    "containerapp",
                    "job",
                    "start",
                    "--name",
                    task_id.rsplit("/", 1)[-1],
                    "--resource-group",
                    self.config["control_plane_group"],
                    "--subscription",
                    self.sub_b,
                ],
            )
            execution = result.get("name")
            task_name = task_id.rsplit("/", 1)[1]
            if (
                not isinstance(execution, str)
                or not re.fullmatch(r"[a-z0-9-]+", execution)
                or not execution.startswith(task_name + "-")
            ):
                raise ValidationError("Controlled start returned an unexpected execution identity")

            def complete() -> bool:
                matches = [item for item in self.job_executions(task_id) if item["name"] == execution]
                if len(matches) > 1:
                    raise ValidationError("Controlled execution inventory is ambiguous")
                if not matches:
                    return False
                status = matches[0]["properties"]["status"]
                if status in TERMINAL and status != "Succeeded":
                    raise ValidationError("Controlled job did not succeed: " + task + "/" + status)
                if status == "Succeeded":
                    execution_artifact.update(self.controlled_execution_artifact(matches[0], artifact))
                    return True
                return False

            self.wait(complete, self.config["deadlines"]["provision"])
        else:
            self.mutate(
                "start controlled " + task,
                task_id,
                ["functionapp", "start", "--ids", task_id],
            )
            self.wait(
                lambda: bool(self.task_telemetry(task, since)),
                self.config["deadlines"]["export"],
            )
            self.drain_function(task)
            self.mutate(
                "stop completed " + task,
                task_id,
                ["functionapp", "stop", "--ids", task_id],
            )
        self.wait_for_quiescence()
        self.state["paused"] = True
        self.save()
        if self.controlled_task_artifact(task, phase) != artifact:
            raise ValidationError("Controlled task artifact changed during execution")
        installed_after = (
            self.verify_function_bytes(task_id, task, self.artifact(phase, "zips", task))
            if self.config["mode"] == "fa"
            else None
        )
        if (
            installed_after is not None
            and installed_after["package_sha256"] != self.config[phase]["zips"][task]["sha256"]
        ):
            raise ValidationError("Controlled Function App package changed during execution")
        records = self.task_telemetry(task, since)
        if not records:
            raise ValidationError("Controlled task has no runtime telemetry evidence: " + task)
        self.evidence(
            "task-barrier-" + digest(label + task + since)[:12],
            {
                "label": label,
                "task": task,
                "id": task_id,
                "since": since,
                "completed_at": datetime.now(UTC).isoformat(),
                "runtime_records": records,
                "runtime_artifact": artifact,
                "execution_artifact": execution_artifact,
                "installed_before": installed_before,
                "installed_after": installed_after,
            },
        )

    def quiescent_snapshot(self) -> dict[str, Any] | None:
        snapshot = {}
        for task, task_id in self.state.get("tasks", {}).items():
            if task == "deployer_task" or self.config["mode"] == "caj":
                job = self.az(
                    [
                        "rest",
                        "--method",
                        "get",
                        "--url",
                        self.rest_url(task_id, "2026-01-01"),
                    ]
                )
                if (
                    job["properties"]["configuration"]["triggerType"] != "Manual"
                    or job["properties"].get("provisioningState") != "Succeeded"
                ):
                    return None
                executions = self.job_executions(task_id)
                if any(execution["properties"]["status"] not in TERMINAL for execution in executions):
                    return None
                snapshot[task] = sorted(
                    (execution["name"], execution["properties"]["status"]) for execution in executions
                )
            else:
                if self.az(["resource", "show", "--ids", task_id])["properties"]["state"] != "Stopped":
                    return None
                snapshot[task] = "Stopped"
        return snapshot

    def wait_for_quiescence(self) -> None:
        previous = None

        def stable() -> bool:
            nonlocal previous
            current = self.quiescent_snapshot()
            ready = current is not None and current == previous
            previous = current
            return ready

        self.wait(stable, self.config["deadlines"]["provision"])

    def pause(self, *, finish_running: bool = False) -> None:
        self.state["paused"] = False
        self.save()
        if self.state.get("tasks"):
            group = self.rg(self.sub_b, self.config["control_plane_group"])
            record = self.state["groups"].get(group)
            if record is None or not self.group_owned(group, record):
                raise ValidationError("Control-plane group ownership changed; no writers were touched")
        for task, task_id in self.state.get("tasks", {}).items():
            if task == "deployer_task" or self.config["mode"] == "caj":
                url = self.cloud["endpoints"]["resourceManager"].rstrip("/") + task_id + "?api-version=2026-01-01"
                job = self.az(["rest", "--method", "get", "--url", url])
                current = job["properties"]["configuration"]
                original = {
                    k: current[k]
                    for k in (
                        "triggerType",
                        "scheduleTriggerConfig",
                        "manualTriggerConfig",
                        "eventTriggerConfig",
                    )
                    if k in current
                }
                self.state.setdefault("task_configurations", {}).setdefault(task, original)
                self.save()
                configuration = {
                    "triggerType": "Manual",
                    "manualTriggerConfig": {
                        "parallelism": 1,
                        "replicaCompletionCount": 1,
                    },
                }
                body = self.root / ".job-patch.json"
                atomic_json(body, {"properties": {"configuration": configuration}})
                try:
                    self.mutate(
                        "pause job " + task,
                        task_id,
                        [
                            "rest",
                            "--method",
                            "patch",
                            "--url",
                            url,
                            "--body",
                            "@" + str(body),
                        ],
                    )
                finally:
                    body.unlink(missing_ok=True)
                executions = self.job_executions(task_id)
                self.evidence("executions-before-pause-" + task, executions)
                if not finish_running and any(e["properties"]["status"] not in TERMINAL for e in executions):
                    self.mutate(
                        "stop job " + task,
                        task_id,
                        [
                            "containerapp",
                            "job",
                            "stop",
                            "--subscription",
                            self.sub_b,
                            "--resource-group",
                            self.config["control_plane_group"],
                            "--name",
                            task_id.split("/")[-1],
                        ],
                    )
                self.wait(
                    lambda tid=task_id: all(e["properties"]["status"] in TERMINAL for e in self.job_executions(tid)),
                    self.config["deadlines"]["provision"],
                )
            else:
                current = self.az(["resource", "show", "--ids", task_id])
                if current["properties"]["state"] == "Running":
                    functions = self.az(
                        [
                            "functionapp",
                            "function",
                            "list",
                            "--name",
                            task_id.rsplit("/", 1)[-1],
                            "--resource-group",
                            self.config["control_plane_group"],
                            "--subscription",
                            self.sub_b,
                        ]
                    )
                    if not isinstance(functions, list):
                        raise ValidationError("Cannot establish the installed Function inventory")
                    if functions:
                        self.drain_function(task)
                self.mutate(
                    "stop Function App " + task,
                    task_id,
                    ["functionapp", "stop", "--ids", task_id],
                )
                self.wait(
                    lambda tid=task_id: self.az(["resource", "show", "--ids", tid])["properties"]["state"] == "Stopped",
                    self.config["deadlines"]["provision"],
                )
        if self.state.get("tasks"):
            self.wait_for_quiescence()
        self.state["paused"] = True
        self.save()

    def stage_tasks(self, phase: str) -> None:
        if not self.state.get("paused"):
            raise ValidationError("Pause all writers and the updater before staging")
        self.wait_for_quiescence()
        # Safe consumers must be installed before resources_task can admit globals.
        for task in ("scaling_task", "diagnostic_settings_task", "resources_task"):
            if self.quiescent_snapshot() is None:
                self.state["paused"] = False
                self.save()
                raise ValidationError("Writer or deployer reactivated before staging")
            task_id = self.state["tasks"][task]
            if self.config["mode"] == "caj":
                self.mutate(
                    f"stage {phase} {task}",
                    task_id,
                    [
                        "containerapp",
                        "job",
                        "update",
                        "--subscription",
                        self.sub_b,
                        "--resource-group",
                        self.config["control_plane_group"],
                        "--name",
                        task_id.split("/")[-1],
                        "--image",
                        self.config[phase]["images"][task],
                    ],
                )
                job = self.az(["resource", "show", "--ids", task_id])
                if job["properties"]["template"]["containers"][0]["image"] != self.config[phase]["images"][task]:
                    raise ValidationError("Staged image digest was not observed")
            else:
                path = self.artifact(phase, "zips", task)
                self.mutate(
                    f"stage {phase} {task}",
                    task_id,
                    [
                        "webapp",
                        "deployment",
                        "source",
                        "config-zip",
                        "--subscription",
                        self.sub_b,
                        "--resource-group",
                        self.config["control_plane_group"],
                        "--name",
                        task_id.split("/")[-1],
                        "--src",
                        str(path),
                        "--track-status",
                        "false",
                    ],
                )
                if self.az(["resource", "show", "--ids", task_id])["properties"]["state"] != "Stopped":
                    self.state["paused"] = False
                    self.save()
                    raise ValidationError("Function App reactivated during paused upload")
                self.verify_function_bytes(task_id, task, path)
        self.wait_for_quiescence()
        self.evidence(
            "staged-" + phase,
            {
                "artifacts": self.config[phase],
                "consumer_first": True,
                "time": datetime.now(UTC).isoformat(),
            },
        )

    def verify_function_bytes(self, task_id: str, task: str, package_path: Path) -> dict[str, Any]:
        expected_id = (
            self.rg(self.sub_b, self.config["control_plane_group"])
            + "/providers/Microsoft.Web/sites/"
            + task.replace("_", "-")
            + "-"
            + self.state["control_plane_id"]
        )
        if task not in TASKS or task_id.lower() != expected_id.lower():
            raise ValidationError("SCM byte observation requires the expected owned Function App")
        if not self.state.get("paused"):
            raise ValidationError("SCM byte observation requires paused writers")
        if (
            self.config["cloud"] != "AzureCloud"
            or self.cloud["endpoints"].get("appServiceResourceId") != "https://appservice.azure.com"
        ):
            raise ValidationError("SCM byte observation requires the existing AzureCloud App Service endpoint")
        hostname = task_id.rsplit("/", 1)[1] + ".scm.azurewebsites.net"
        token_response = self.az(
            [
                "account",
                "get-access-token",
                "--resource",
                self.cloud["endpoints"]["appServiceResourceId"],
                "--subscription",
                self.sub_b,
            ]
        )
        token = token_response.get("accessToken")
        if not isinstance(token, str) or not token:
            raise ValidationError("Existing operator could not obtain an App Service read token")
        with zipfile.ZipFile(package_path) as package:
            expected = hashlib.sha256(package.read(task + "/task.py")).hexdigest()
        request = urllib.request.Request(
            "https://" + hostname + "/api/vfs/site/wwwroot/" + task + "/task.py",
        )
        request.add_unredirected_header("Authorization", "Bearer " + token)

        def installed() -> bool:
            try:
                with urllib.request.urlopen(request, timeout=30) as response:
                    return hashlib.sha256(response.read()).hexdigest() == expected
            except urllib.error.HTTPError as exc:
                if exc.code == 404:
                    return False
                raise ValidationError("Cannot verify paused Function App content through SCM") from None

        self.wait(installed, self.config["deadlines"]["provision"])
        proof = {
            "id": task_id,
            "package_sha256": file_digest(package_path),
            "task_py_sha256": expected,
            "paused": True,
            "observed_at": datetime.now(UTC).isoformat(),
        }
        self.evidence("installed-" + digest(task_id + expected)[:12], proof)
        return proof

    def resume_periodic(self) -> None:
        self.state["paused"] = False
        self.save()
        for task in TASKS:
            task_id = self.state["tasks"][task]
            if self.config["mode"] == "fa":
                self.mutate(
                    "start Function App " + task,
                    task_id,
                    ["functionapp", "start", "--ids", task_id],
                )
            else:
                body = self.root / ".job-patch.json"
                atomic_json(
                    body,
                    {"properties": {"configuration": self.state["task_configurations"][task]}},
                )
                try:
                    url = self.cloud["endpoints"]["resourceManager"].rstrip("/") + task_id + "?api-version=2026-01-01"
                    self.mutate(
                        "resume job " + task,
                        task_id,
                        [
                            "rest",
                            "--method",
                            "patch",
                            "--url",
                            url,
                            "--body",
                            "@" + str(body),
                        ],
                    )
                finally:
                    body.unlink(missing_ok=True)

        def restored() -> bool:
            for task in TASKS:
                task_id = self.state["tasks"][task]
                if self.config["mode"] == "fa":
                    if self.az(["resource", "show", "--ids", task_id])["properties"]["state"] != "Running":
                        return False
                else:
                    job = self.az(
                        [
                            "rest",
                            "--method",
                            "get",
                            "--url",
                            self.rest_url(task_id, "2026-01-01"),
                        ]
                    )
                    configuration = job["properties"]["configuration"]
                    if any(
                        configuration.get(key) != value
                        for key, value in self.state["task_configurations"][task].items()
                    ):
                        return False
            deployer = self.state["tasks"]["deployer_task"]
            job = self.az(
                [
                    "rest",
                    "--method",
                    "get",
                    "--url",
                    self.rest_url(deployer, "2026-01-01"),
                ]
            )
            return job["properties"]["configuration"]["triggerType"] == "Manual" and all(
                execution["properties"]["status"] in TERMINAL for execution in self.job_executions(deployer)
            )

        self.wait(restored, self.config["deadlines"]["provision"])

    def capture_grants(self, phase: str) -> None:
        principals = self.state.get("runtime_principals", {})
        if not principals:
            raise ValidationError("Runtime identities are required before grant comparison")
        for resource_id, principal in principals.items():
            resource = self.az(["resource", "show", "--ids", resource_id])
            observed = (resource.get("identity") or {}).get("principalId") or resource.get("properties", {}).get(
                "principalId"
            )
            if not isinstance(observed, str) or observed.lower() != principal.lower():
                raise ValidationError("Runtime identity changed after installation: " + resource_id)
        principal_ids = {principal.lower() for principal in principals.values()}
        owned_scopes = [group.lower() for group in self.installer_group_ids()]
        inventories: dict[str, Any] = {
            "schema": 2,
            "identities": sorted(
                ({"resource_id": key.lower(), "principal_id": value.lower()} for key, value in principals.items()),
                key=lambda item: item["resource_id"],
            ),
            "subscriptions": {},
        }
        for sub in self.config["subscriptions"]:
            assignments = self.az(
                [
                    "role",
                    "assignment",
                    "list",
                    "--all",
                    "--include-inherited",
                    "--fill-principal-name",
                    "false",
                    "--fill-role-definition-name",
                    "false",
                    "--subscription",
                    sub,
                ]
            )
            relevant = [
                assignment
                for assignment in assignments
                if assignment.get("principalId", "").lower() in principal_ids
                or any(
                    assignment.get("scope", "").lower() == scope
                    or assignment.get("scope", "").lower().startswith(scope + "/")
                    for scope in owned_scopes
                )
            ]
            definitions = {
                definition["id"].rsplit("/", 1)[-1].lower(): definition
                for definition in self.az(["role", "definition", "list", "--subscription", sub])
            }
            normalized_assignments = []
            referenced = {}
            for assignment in relevant:
                definition_id = assignment["roleDefinitionId"]
                guid = definition_id.rsplit("/", 1)[-1].lower()
                definition = definitions.get(guid)
                if definition is None:
                    result = self.az(
                        [
                            "rest",
                            "--method",
                            "get",
                            "--url",
                            self.rest_url(definition_id, "2022-04-01"),
                        ]
                    )
                    definition = result["properties"]
                if "permissions" not in definition or "assignableScopes" not in definition:
                    raise ValidationError("Referenced role definition is incomplete")
                permissions = [
                    {
                        key: sorted(action.lower() for action in block.get(key, []))
                        for key in (
                            "actions",
                            "notActions",
                            "dataActions",
                            "notDataActions",
                        )
                    }
                    for block in definition["permissions"]
                ]
                referenced[guid] = {
                    "permissions": sorted(permissions, key=digest),
                    "assignableScopes": sorted(scope.lower() for scope in definition["assignableScopes"]),
                }
                normalized_assignments.append(
                    {
                        "id": assignment["id"].lower(),
                        "principalId": assignment["principalId"].lower(),
                        "roleDefinitionId": guid,
                        "scope": assignment["scope"].lower(),
                        "condition": assignment.get("condition"),
                        "conditionVersion": assignment.get("conditionVersion"),
                    }
                )
            inventories["subscriptions"][sub] = {
                "assignments": sorted(normalized_assignments, key=lambda item: item["id"]),
                "definitions": referenced,
            }
        self.evidence("grants-" + phase, inventories)
        baseline = self.state["evidence"].get("grants-baseline")
        if baseline is not None and baseline.get("schema") != 2:
            raise ValidationError("Baseline grant evidence lacks scoped identity proof; use a fresh isolated cell")
        if baseline is not None and digest(inventories) != digest(baseline):
            raise ValidationError(
                "Runtime identities, assigned/inherited grants or referenced role definitions changed after baseline"
            )

    def task_setting(self, task: str, key: str) -> str | None:
        if task not in TASKS or not (
            key in {"CONTROL_PLANE_REGION", "RESOURCE_PROVIDER_CONFIGS"}
            or (task == "scaling_task" and key in {"FORWARDER_IMAGE", "PII_SCRUBBER_RULES"})
        ):
            raise ValidationError("Unsupported lab task setting")
        target = self.state["tasks"][task]
        if self.config["mode"] == "fa":
            entries = self.az(["functionapp", "config", "appsettings", "list", "--ids", target])
        else:
            job = self.az(["resource", "show", "--ids", target])
            entries = job["properties"]["template"]["containers"][0]["env"]
        matches = [item for item in entries if item["name"] == key]
        if len(matches) > 1 or (matches and not isinstance(matches[0].get("value"), str)):
            raise ValidationError("Lab setting cannot be read as an unambiguous nonsecret value")
        return matches[0]["value"] if matches else None

    def set_task_setting(self, task: str, key: str, value: str | None) -> None:
        if task not in TASKS or key not in {"CONTROL_PLANE_REGION", "RESOURCE_PROVIDER_CONFIGS"}:
            raise ValidationError("Unsupported lab task setting")
        if not self.state.get("paused"):
            raise ValidationError("Pause all writers before changing a lab setting")
        before = self.task_setting(task, key)
        self.wait_for_quiescence()
        target = self.state["tasks"][task]
        args = (
            ["functionapp", "config", "appsettings", "set" if value is not None else "delete", "--ids", target]
            if self.config["mode"] == "fa"
            else ["containerapp", "job", "update", "--ids", target]
        )
        fd, name = tempfile.mkstemp(dir=self.root, prefix=".parameters-setting-", suffix=".json")
        try:
            with os.fdopen(fd, "w") as handle:
                json.dump({key: value}, handle)
            if self.config["mode"] == "fa":
                args += ["--settings", "@" + name] if value is not None else ["--setting-names", key]
            else:
                args += ["--set-env-vars", key + "=" + value] if value is not None else ["--remove-env-vars", key]
            self.mutate("update lab setting " + task + "/" + key, target, args)
        finally:
            Path(name).unlink(missing_ok=True)
        if self.task_setting(task, key) != value:
            raise ValidationError("Updated lab setting did not match readback")
        self.wait_for_quiescence()
        self.evidence(
            "setting-change-" + digest([task, key, datetime.now(UTC).isoformat()])[:12],
            {"task": task, "name": key, "before": before, "after": value},
        )

    def owned_setting(self, source: str) -> dict[str, Any] | None:
        settings = self.az(
            ["monitor", "diagnostic-settings", "list", "--resource", source, "--subscription", source.split("/")[2]]
        )
        settings = settings.get("value", []) if isinstance(settings, dict) else settings
        matches = [item for item in settings if item["name"].lower() == self.state["setting_name"]]
        if len(matches) > 1:
            raise ValidationError("Diagnostic setting ownership is ambiguous")
        return matches[0] if matches else None

    def check_filter_effects(self, excluded: set[str], label: str) -> None:
        resources = self.cache("resources.json")
        assignments = self.cache("assignments.json")
        if any(region.lower() == "global" for regions in resources.values() for region in regions):
            raise ValidationError("Filter discovery published a global bucket")
        for source, info in self.state["sources"].items():
            sub, region = info["subscription"], self.config["region"]
            included = source not in excluded
            if resources.get(sub, {}).get(region, {}).get(source.lower(), {}).get("include") is not included:
                raise ValidationError("Filter metadata differs from the expected inclusion: " + source)
            setting = self.owned_setting(source)
            if not included:
                if setting is not None:
                    raise ValidationError("Filtered source retains an owned export: " + source)
            else:
                config_id = assignments.get(sub, {}).get(region, {}).get("resources", {}).get(source.lower())
                expected = (
                    self.rg(sub, self.config["control_plane_group"])
                    + "/providers/Microsoft.Storage/storageAccounts/ddlogstorage"
                    + str(config_id)
                )
                if not config_id or setting is None or setting.get("storageAccountId", "").lower() != expected.lower():
                    raise ValidationError("Included source lost its exact owned route: " + source)
        self.evidence("filter-resources-" + label, resources)
        self.evidence("filter-assignments-" + label, assignments)
        self.evidence("filter-result-" + label, {"excluded": sorted(excluded), "completed": True})

    def exercise_filters(self) -> None:
        self.pause()
        self.capture_exports("candidate")
        regional = {
            source: self.owned_setting(source)
            for source, info in self.state["sources"].items()
            if info["kind"] == "regional"
        }
        if not regional or any(setting is None for setting in regional.values()):
            raise ValidationError("Filter rehearsal requires an established regional control route")
        original_provider = self.task_setting("resources_task", "RESOURCE_PROVIDER_CONFIGS")
        provider_excluded = {
            source for source in self.state["sources"] if "/providers/microsoft.cdn/" in source.lower()
        }
        if not provider_excluded:
            raise ValidationError("Provider filter rehearsal requires a discovered CDN fixture")
        self.set_task_setting(
            "resources_task",
            "RESOURCE_PROVIDER_CONFIGS",
            json.dumps(
                {"logs_enabled_default": True, "providers": [{"namespace": "Microsoft.Cdn", "logs_enabled": False}]}
            ),
        )
        self.run_task_once("resources_task", "provider-filter-discovery", phase="candidate")
        self.run_task_once("diagnostic_settings_task", "provider-filter-removal", phase="candidate")
        self.check_filter_effects(provider_excluded, "provider-excluded")
        self.set_task_setting("resources_task", "RESOURCE_PROVIDER_CONFIGS", original_provider)
        self.run_task_once("resources_task", "provider-reincluded-discovery", phase="candidate")
        self.run_task_once("diagnostic_settings_task", "provider-reincluded-exports", phase="candidate")
        self.check_filter_effects(set(), "provider-reincluded")

        originals = {task: self.task_setting(task, "CONTROL_PLANE_REGION") for task in TASKS}
        if any(value is None or value.lower() != self.config["region"] for value in originals.values()):
            raise ValidationError("Existing task region differs from the installed physical region")
        # These consumers have already been staged and verified before this rehearsal.
        for task in TASKS:
            self.set_task_setting(task, "CONTROL_PLANE_REGION", self.config["region"].upper())
        global_sources = {source for source, info in self.state["sources"].items() if info["kind"] != "regional"}
        for source in sorted(global_sources):
            self.tag(source, False)
        shared_env = (
            self.rg(self.sub_b, self.config["control_plane_group"])
            + "/providers/Microsoft.App/managedEnvironments/dd-log-forwarder-env-"
            + self.state["control_plane_id"]
            + "-"
            + self.config["region"]
        )
        before_env = self.az(["resource", "show", "--ids", shared_env])
        if before_env.get("properties", {}).get("provisioningState") != "Succeeded":
            raise ValidationError("Shared environment is not healthy before the mixed-case rehearsal")
        self.run_task_once("resources_task", "mixed-case-tag-discovery", phase="candidate")
        self.run_task_once("diagnostic_settings_task", "mixed-case-tag-export-removal", phase="candidate")
        self.run_task_once("scaling_task", "mixed-case-filter-scaling-first", phase="candidate")
        self.run_task_once("scaling_task", "mixed-case-filter-scaling-second", phase="candidate")
        self.check_filter_effects(global_sources, "mixed-case-tag-excluded")
        after_env = self.az(["resource", "show", "--ids", shared_env])
        if (
            after_env["id"].lower() != before_env["id"].lower()
            or after_env["properties"].get("provisioningState") != "Succeeded"
        ):
            raise ValidationError("Shared environment did not survive mixed-case filter reconciliation")
        for source, setting in regional.items():
            if self.owned_setting(source) != setting:
                raise ValidationError("Regional diagnostic setting changed during filter reconciliation")
        self.capture_grants("mixed-case-filters")
        self.evidence(
            "mixed-case-environment",
            {"id": after_env["id"], "state": "Succeeded", "live_delete_region_branch_claimed": False},
        )
        for source in sorted(global_sources):
            self.tag(source, True)
        for task, value in originals.items():
            self.set_task_setting(task, "CONTROL_PLANE_REGION", value)
        self.run_task_once("resources_task", "mixed-case-reincluded-discovery", phase="candidate")
        self.run_task_once("scaling_task", "mixed-case-reincluded-scaling", phase="candidate")
        self.run_task_once("diagnostic_settings_task", "mixed-case-reincluded-exports", phase="candidate")
        self.check_filter_effects(set(), "mixed-case-reincluded")
        self.resume_periodic()
        self.delivery("filters-reincluded", globals_expected=True)

    def cache(self, name: str) -> dict[str, Any]:
        account = self.state["cache_account"]
        with (
            self.storage_auth(self.sub_b, self.config["control_plane_group"], account),
            tempfile.TemporaryDirectory(dir=self.root) as tmp,
        ):
            destination = Path(tmp) / "cache.json"
            self.az(
                [
                    "storage",
                    "blob",
                    "download",
                    "--subscription",
                    self.sub_b,
                    "--account-name",
                    account,
                    "--auth-mode",
                    "key",
                    "--container-name",
                    "control-plane-cache",
                    "--name",
                    name,
                    "--file",
                    str(destination),
                    "--overwrite",
                    "true",
                ]
            )
            return json.loads(destination.read_text())

    def forwarder_catalog(self, label: str, *, require_assigned: bool = True) -> dict[str, Any]:
        """Include actual owned destinations even when they are absent from the latest assignments."""
        if not self.state.get("paused"):
            raise ValidationError("Owned destination inventory requires quiescent writers")
        self.wait_for_quiescence()
        catalog: dict[str, Any] = {}
        resources = []
        for sub in self.config["subscriptions"]:
            group = self.rg(sub, self.config["control_plane_group"])
            record = self.state["groups"].get(group)
            if record is None or not self.group_owned(group, record):
                raise ValidationError("Cannot inventory destinations outside a confirmed owned scope")
            rows = self.az(
                ["resource", "list", "--subscription", sub, "--resource-group", self.config["control_plane_group"]]
            )
            storage, jobs = {}, {}
            for row in rows:
                kind, name = row["type"].lower(), row["name"].lower()
                prefix = (
                    "ddlogstorage"
                    if kind == "microsoft.storage/storageaccounts"
                    else "dd-log-forwarder-"
                    if kind == "microsoft.app/jobs"
                    else None
                )
                if prefix is None or not name.startswith(prefix):
                    continue
                config_id = name[len(prefix) :]
                if not re.fullmatch(r"[a-f0-9]{12}", config_id):
                    raise ValidationError("An unrecognized forwarding resource prevents complete destination inventory")
                expected = (
                    group
                    + "/providers/"
                    + (
                        "Microsoft.Storage/storageAccounts/"
                        if kind == "microsoft.storage/storageaccounts"
                        else "Microsoft.App/jobs/"
                    )
                    + name
                )
                if row["id"].lower() != expected.lower():
                    raise ValidationError("Destination enumeration returned an unexpected ARM ID")
                target = storage if kind == "microsoft.storage/storageaccounts" else jobs
                if config_id in target:
                    raise ValidationError("Duplicate forwarding destination identity")
                target[config_id] = row
            if storage.keys() != jobs.keys():
                raise ValidationError("Unpaired forwarding storage/job requires reconciliation before full drain")
            for config_id, account in storage.items():
                region = account["location"].lower()
                if not re.fullmatch(r"[a-z0-9]+", region) or region == "global":
                    raise ValidationError("Owned forwarding storage lacks a physical region")
                catalog.setdefault(sub, {}).setdefault(region, {"configurations": {}})["configurations"][config_id] = (
                    "storageaccount"
                )
                resources.append({"storage_id": account["id"], "job_id": jobs[config_id]["id"], "region": region})
        assigned = {
            (sub, region, config_id)
            for sub, regions in (self.cache("assignments.json") if require_assigned else {}).items()
            for region, assignment in regions.items()
            for config_id in assignment["configurations"]
        }
        observed = {
            (sub, region, config_id)
            for sub, regions in catalog.items()
            for region, assignment in regions.items()
            for config_id in assignment["configurations"]
        }
        if assigned - observed:
            raise ValidationError("An assigned destination is missing from the owned storage/job inventory")
        self.evidence(
            "owned-forwarder-catalog-" + label, {"catalog": catalog, "resources": resources, "complete": True}
        )
        return catalog

    def forwarder_definition(
        self, job: dict[str, Any], subscription: str, config_id: str, storage_region: str
    ) -> dict[str, Any]:
        group = self.rg(subscription, self.config["control_plane_group"])
        expected_id = group + "/providers/Microsoft.App/jobs/dd-log-forwarder-" + config_id
        identity = job.get("identity")
        if identity is None:
            identity = {}
        if not isinstance(identity, dict):
            raise ValidationError("Forwarder identity has an unexpected provider response")
        properties = job.get("properties") or {}
        configuration = properties.get("configuration") or {}
        if (
            str(job.get("id", "")).lower() != expected_id.lower()
            or str(job.get("type", "")).lower() != "microsoft.app/jobs"
            or str(identity.get("type", "None")).lower() != "none"
            or identity.get("principalId")
            or identity.get("userAssignedIdentities")
            or properties.get("provisioningState") != "Succeeded"
            or configuration.get("triggerType") != "Schedule"
        ):
            raise ValidationError("Forwarder identity or configuration differs from the existing source contract")
        environment = str(properties.get("environmentId", "")).lower()
        expected_environment = (
            group.lower()
            + "/providers/microsoft.app/managedenvironments/dd-log-forwarder-env-"
            + self.state["control_plane_id"]
            + "-"
        )
        if not environment.startswith(expected_environment) or not re.fullmatch(
            r"[a-z0-9-]+", environment.removeprefix(expected_environment)
        ):
            raise ValidationError("Forwarder environment is outside its installed control-plane scope")
        image = self.config.get("bootstrap_registry", DEFAULT_BOOTSTRAP_REGISTRY) + "/forwarder:latest"
        template = properties.get("template") or {}
        container_name = self.bound_job_container(template, image)
        if container_name != "forwarder":
            raise ValidationError("Unexpected forwarder container name")
        env = template["containers"][0].get("env", [])
        secret_names = [item.get("name") for item in configuration.get("secrets", [])]
        if any(not isinstance(name, str) for name in secret_names) or sorted(secret_names) != [
            "connection-string",
            "dd-api-key",
        ]:
            raise ValidationError("Forwarder secret inventory differs from the existing source contract")
        expected = {
            "AzureWebJobsStorage": ("secretRef", "connection-string"),
            "DD_API_KEY": ("secretRef", "dd-api-key"),
            "DD_SITE": ("value", self.config["datadog_site"]),
            "CONTROL_PLANE_ID": ("value", self.state["control_plane_id"]),
            "CONFIG_ID": ("value", config_id),
        }
        for name, (field, value) in expected.items():
            matches = [item for item in env if item.get("name") == name]
            if (
                len(matches) != 1
                or matches[0].get(field) != value
                or (field == "secretRef" and matches[0].get("value"))
            ):
                raise ValidationError("Forwarder settings differ from the installed source and secret references")
        return {
            "id": expected_id.lower(),
            "storage_id": (group + "/providers/Microsoft.Storage/storageAccounts/ddlogstorage" + config_id).lower(),
            "storage_region": storage_region,
            "environment_id": environment,
            "job_location": job.get("location"),
            "identity_type": "None",
            "image": image,
            "container_name": container_name,
            "reference_names": ["connection-string", "dd-api-key"],
            "authentication": "existing connection-string and Datadog API-key secret references; no managed identity",
        }

    def capture_forwarder_artifacts(self, phase: str) -> None:
        key = "forwarder-artifacts-" + phase
        self.evidence(key, {"complete": False})
        delivery = self.state["evidence"].get("delivery-" + phase, {})
        if (
            not self.state.get("paused")
            or delivery.get("complete") is not True
            or delivery.get("phase") != phase
            or delivery.get("run_id") != self.run_id
            or delivery.get("config_digest") != self.state["config_digest"]
        ):
            raise ValidationError("Forwarder observation requires paused writers and this phase's completed delivery")
        since = datetime.fromisoformat(delivery["started_at"])
        catalog = self.forwarder_catalog("artifacts-" + phase)
        observations = []
        for sub, regions in catalog.items():
            for region, assignment in regions.items():
                for config_id in assignment["configurations"]:
                    job_id = (
                        self.rg(sub, self.config["control_plane_group"])
                        + "/providers/Microsoft.App/jobs/dd-log-forwarder-"
                        + config_id
                    )
                    before = self.forwarder_definition(
                        self.az(["resource", "show", "--ids", job_id]), sub, config_id, region
                    )
                    completed: dict[str, Any] = {}

                    def succeeded(job_id=job_id, before=before, completed=completed) -> bool:
                        for execution in self.job_executions(job_id):
                            properties = execution.get("properties") or {}
                            try:
                                started = datetime.fromisoformat(properties["startTime"].replace("Z", "+00:00"))
                            except (KeyError, ValueError, AttributeError):
                                continue
                            if started.tzinfo is None or started < since:
                                continue
                            status = properties.get("status")
                            if status in TERMINAL and status != "Succeeded":
                                self.evidence(
                                    "forwarder-failure-" + digest([phase, job_id, execution.get("name")])[:12],
                                    {
                                        "job_id": job_id,
                                        "execution_name": execution.get("name"),
                                        "status": status,
                                        "started_at": properties["startTime"],
                                    },
                                )
                                raise ValidationError("Forwarder execution failed during the delivery phase")
                            if status != "Succeeded":
                                continue
                            observed = self.controlled_execution_artifact(execution, before)
                            if not completed:
                                completed.update(observed, started_at=properties["startTime"])
                        return bool(completed)

                    self.wait(succeeded, self.config["deadlines"]["provision"])
                    after = self.forwarder_definition(
                        self.az(["resource", "show", "--ids", job_id]), sub, config_id, region
                    )
                    if before != after:
                        raise ValidationError("Forwarder definition changed during runtime observation")
                    observations.append({"definition": before, "execution": completed})
        if not observations:
            raise ValidationError("No owned forwarder runtime artifacts were observed")
        self.wait_for_quiescence()
        self.evidence(
            key,
            {
                "complete": True,
                "phase": phase,
                "run_id": self.run_id,
                "config_digest": self.state["config_digest"],
                "collector_sha256": HARNESS_SHA256,
                "delivery_sha256": digest(delivery),
                "observations": observations,
                "runtime_pull_digest_proven": False,
                "scope": "Owned forwarder configuration/identity and exact completed execution templates; mutable-tag resolution is not pulled-image proof",
            },
        )

    def remember_buffer_acknowledgements(self, observation: dict[str, Any], label: str) -> None:
        for account in observation.get("accounts", []):
            for row in account["blobs"]:
                if (
                    row.get("stable_input", account.get("stable_blobs")) is not True
                    or row["cursor"] != row["bytes"]
                    or not row["bytes"]
                    or not all(row.get(key) for key in ("etag", "last_modified"))
                ):
                    continue
                key = buffer_acknowledgement_key(account["storage_id"], row)
                self.state["buffer_acknowledgements"].setdefault(
                    key,
                    {
                        "storage_id": account["storage_id"],
                        "input": buffer_input(row),
                        "cursor": row["cursor"],
                        "observed_at": observation["observed_at"],
                        "observation": label,
                    },
                )

    def observe_buffers(self, label: str, *, catalog: dict[str, Any] | None = None) -> dict[str, Any]:
        """Observe all forwarder input bytes and persisted acknowledgements, without deleting anything."""
        constants = (Path(__file__).resolve().parents[1] / "forwarder/internal/storage/constants.go").read_text()
        declaration = re.search(r"var IgnoredContainers = \[\]string\{([^}]+)\}", constants)
        if declaration is None:
            raise ValidationError("Cannot derive the forwarder's ignored containers")
        ignored = set(json.loads("[" + declaration[1] + "]"))
        blobs_source = (Path(__file__).resolve().parents[1] / "forwarder/internal/storage/blobs.go").read_text()
        lookback = re.search(r"const LookBackPeriod = -(\d+) \* time.Hour", blobs_source)
        current = re.search(
            r"func \(b \*Blob\) IsCurrent\(now time.Time\) bool \{\s*"
            r"cutoff := now.Add\(LookBackPeriod\)\s*"
            r"return b.CreationTime.After\(cutoff\) \|\| b.LastModified.After\(cutoff\)\s*\}",
            blobs_source,
        )
        if lookback is None or current is None:
            raise ValidationError("Cannot derive the forwarder's creation/modification cursor expiry")
        lookback_seconds = int(lookback[1]) * 3600
        if "buffer_acknowledgements" not in self.state:
            self.state["buffer_acknowledgements"] = {}
            # Preserve complete native observations before a resumed drain reuses its snapshot labels.
            for key, observation in self.state["evidence"].items():
                if key.startswith("buffers-"):
                    self.remember_buffer_acknowledgements(observation, key)
        accounts = []
        for sub, regions in (self.cache("assignments.json") if catalog is None else catalog).items():
            if sub not in self.config["subscriptions"]:
                raise ValidationError("Buffer inventory left the monitored subscriptions")
            for region, assignment in regions.items():
                if not re.fullmatch(r"[a-z0-9]+", region) or region == "global":
                    raise ValidationError("Buffer inventory requires a physical region")
                for config_id in assignment["configurations"]:
                    if not re.fullmatch(r"[a-f0-9]{12}", config_id):
                        raise ValidationError("Unrecognized forwarder configuration ID")
                    account = "ddlogstorage" + config_id
                    group = self.rg(sub, self.config["control_plane_group"])
                    storage_id = group + "/providers/Microsoft.Storage/storageAccounts/" + account
                    job_id = group + "/providers/Microsoft.App/jobs/dd-log-forwarder-" + config_id
                    storage = self.az(["resource", "show", "--ids", storage_id])
                    job = self.az(["resource", "show", "--ids", job_id])
                    if (
                        storage["id"].lower() != storage_id.lower()
                        or storage["location"].lower() != region
                        or job["id"].lower() != job_id.lower()
                    ):
                        raise ValidationError("Forwarder buffer resources differ from the observed assignments")
                    with self.storage_auth(sub, self.config["control_plane_group"], account):
                        common = ["--subscription", sub, "--account-name", account, "--auth-mode", "key"]

                        def inventory(options: list[str]) -> list[dict[str, Any]]:
                            rows = []
                            containers = self.az(["storage", "container", "list", *options, "--num-results", "*"])
                            for container in containers:
                                if container["name"] in ignored:
                                    continue
                                blobs = self.az(
                                    [
                                        "storage",
                                        "blob",
                                        "list",
                                        *options,
                                        "--container-name",
                                        container["name"],
                                        "--num-results",
                                        "*",
                                        "--include",
                                        "sv",
                                    ]
                                )
                                for blob in blobs:
                                    props = blob["properties"]
                                    if blob.get("snapshot") or blob.get("versionId") or props.get("versionId"):
                                        raise ValidationError(
                                            "Versioned or snapshotted buffer cannot be reconciled with unversioned cursors"
                                        )
                                    size, modified, etag = (
                                        props.get("contentLength"),
                                        props.get("lastModified"),
                                        props.get("etag"),
                                    )
                                    created = props.get("creationTime")
                                    if (
                                        type(size) is not int
                                        or size < 0
                                        or not isinstance(modified, str)
                                        or not isinstance(etag, str)
                                        or not etag
                                        or not isinstance(created, str)
                                    ):
                                        raise ValidationError("Incomplete buffer blob metadata")
                                    if datetime.fromisoformat(modified.replace("Z", "+00:00")).tzinfo is None:
                                        raise ValidationError("Buffer write timestamp lacks a timezone")
                                    if datetime.fromisoformat(created.replace("Z", "+00:00")).tzinfo is None:
                                        raise ValidationError("Buffer creation timestamp lacks a timezone")
                                    rows.append(
                                        {
                                            "container": container["name"],
                                            "blob": blob["name"],
                                            "bytes": size,
                                            "last_modified": modified,
                                            "etag": etag,
                                            "created_at": created,
                                        }
                                    )
                            return sorted(rows, key=lambda entry: (entry["container"], entry["blob"]))

                        before_executions = self.job_executions(job_id)
                        before = inventory(common)
                        progress = {}
                        for filename, default in (("cursors.json", {}), ("deadletterqueue.json", [])):
                            exists = self.az(
                                [
                                    "storage",
                                    "blob",
                                    "exists",
                                    *common,
                                    "--container-name",
                                    "dd-forwarder",
                                    "--name",
                                    filename,
                                ]
                            )
                            if type(exists.get("exists")) is not bool:
                                raise ValidationError("Buffer progress existence is unknown")
                            value = default
                            if exists["exists"]:
                                with tempfile.TemporaryDirectory(dir=self.root) as directory:
                                    path = Path(directory) / "progress.json"
                                    path.touch(mode=0o600)
                                    self.az(
                                        [
                                            "storage",
                                            "blob",
                                            "download",
                                            *common,
                                            "--container-name",
                                            "dd-forwarder",
                                            "--name",
                                            filename,
                                            "--file",
                                            str(path),
                                            "--overwrite",
                                            "true",
                                        ]
                                    )
                                    value = json.loads(path.read_text())
                            progress[filename] = value
                        cursors, deadletters = progress["cursors.json"], progress["deadletterqueue.json"]
                        if (
                            not isinstance(cursors, dict)
                            or any(type(value) is not int or value < 0 for value in cursors.values())
                            or (deadletters is not None and not isinstance(deadletters, list))
                        ):
                            raise ValidationError("Invalid persisted cursor or dead-letter state")
                        after = inventory(common)
                        after_executions = self.job_executions(job_id)
                    stable_blobs = before == after
                    before_inputs = {(row["container"], row["blob"]): row for row in before}
                    for row in after:
                        row["stable_input"] = before_inputs.get((row["container"], row["blob"])) == row
                        cursor_key = row["container"] + "/" + row["blob"]
                        row["cursor"] = cursors.get(cursor_key, 0)
                        row["cursor_present"] = cursor_key in cursors
                        if row["cursor"] > row["bytes"]:
                            raise ValidationError("Forwarder cursor exceeds the actual blob length")
                        row["acknowledged_bytes"] = row["cursor"]
                        prior = self.state["buffer_acknowledgements"].get(buffer_acknowledgement_key(storage_id, row))
                        created = datetime.fromisoformat(row["created_at"].replace("Z", "+00:00"))
                        modified = datetime.fromisoformat(row["last_modified"].replace("Z", "+00:00"))
                        if (
                            row["stable_input"]
                            and not row["cursor_present"]
                            and (datetime.now(UTC) - max(created, modified)).total_seconds() >= lookback_seconds
                            and prior is not None
                            and prior["input"].get("created_at", row["created_at"]) == row["created_at"]
                        ):
                            row["acknowledged_bytes"] = prior["cursor"]
                            row["acknowledgement_evidence"] = {
                                "sha256": digest(prior),
                                "reason": "Previously fully acknowledged unchanged input; cursor absent beyond forwarder lookback",
                            }
                    executions = [
                        {
                            "name": item["name"],
                            "status": item["properties"]["status"],
                            "started_at": item["properties"].get("startTime"),
                        }
                        for item in after_executions
                    ]
                    accounts.append(
                        {
                            "subscription": sub,
                            "region": region,
                            "config_id": config_id,
                            "storage_id": storage["id"],
                            "job_id": job["id"],
                            "observed_at": datetime.now(UTC).isoformat(),
                            "stable_blobs": stable_blobs,
                            "stable_executions": before_executions == after_executions,
                            "executions": executions,
                            "pending_bytes": sum(row["bytes"] - row["acknowledged_bytes"] for row in after),
                            "deadletter_count": len(deadletters or []),
                            "blobs": after,
                        }
                    )
        if not accounts:
            raise ValidationError("No actual forwarder destinations were available for buffer observation")
        observation = {
            "observed_at": datetime.now(UTC).isoformat(),
            "accounts": accounts,
            "scope": "current visible buffers; not a delayed-write or lossless-drain claim",
        }
        self.remember_buffer_acknowledgements(observation, "buffers-" + label)
        self.evidence("buffers-" + label, observation)
        return observation

    def routes_ready(self, globals_expected: bool) -> bool:
        account = self.state["cache_account"]
        with self.storage_auth(self.sub_b, self.config["control_plane_group"], account):
            for name in ("resources.json", "assignments.json"):
                result = self.az(
                    [
                        "storage",
                        "blob",
                        "exists",
                        "--subscription",
                        self.sub_b,
                        "--account-name",
                        account,
                        "--auth-mode",
                        "key",
                        "--container-name",
                        "control-plane-cache",
                        "--name",
                        name,
                    ]
                )
                if not isinstance(result, dict) or type(result.get("exists")) is not bool:
                    raise ValidationError("Cache blob existence is unknown")
                if not result["exists"]:
                    return False
        resources = self.cache("resources.json")
        assignments = self.cache("assignments.json")
        for source, info in self.state["sources"].items():
            sub = info["subscription"]
            bucket = resources.get(sub, {}).get(self.config["region"], {})
            if not globals_expected and info["kind"] != "regional":
                source_id = source.lower()
                if any(source_id in entries for regions in resources.values() for entries in regions.values()):
                    raise ValidationError("Baseline admitted a global source")
                if any(
                    source_id in region.get("resources", {})
                    for regions in assignments.values()
                    for region in regions.values()
                ):
                    raise ValidationError("Baseline retains a global assignment")
                settings = self.az(
                    [
                        "monitor",
                        "diagnostic-settings",
                        "list",
                        "--subscription",
                        sub,
                        "--resource",
                        source,
                    ]
                )
                settings = settings.get("value", []) if isinstance(settings, dict) else settings
                if any(setting["name"].lower() == self.state["setting_name"] for setting in settings):
                    raise ValidationError("Baseline retains an active global export")
                continue
            if source.lower() not in bucket:
                return False
            region = assignments.get(sub, {}).get(self.config["region"], {})
            config_id = region.get("resources", {}).get(source.lower())
            if not config_id:
                return False
            expected = (
                self.rg(sub, self.config["control_plane_group"])
                + "/providers/Microsoft.Storage/storageAccounts/ddlogstorage"
                + config_id
            )
            settings = self.az(
                [
                    "monitor",
                    "diagnostic-settings",
                    "list",
                    "--subscription",
                    sub,
                    "--resource",
                    source,
                ]
            )
            settings = settings.get("value", []) if isinstance(settings, dict) else settings
            if not any(
                value["name"].lower() == self.state["setting_name"]
                and value.get("storageAccountId", "").lower() == expected.lower()
                for value in settings
            ):
                return False
        return True

    def delivery(self, phase: str, globals_expected: bool) -> None:
        receipt: dict[str, Any] = {
            "complete": False,
            "phase": phase,
            "run_id": self.run_id,
            "config_digest": self.state["config_digest"],
            "collector_sha256": HARNESS_SHA256,
            "started_at": datetime.now(UTC).isoformat(),
            "globals_expected": globals_expected,
            "sources": [],
            "rejected_globals": [],
        }
        self.evidence("delivery-" + phase, receipt)
        self.wait(
            lambda: self.routes_ready(globals_expected),
            self.config["deadlines"]["export"],
        )
        resources = self.cache("resources.json")
        assignments = self.cache("assignments.json")
        for cache in (resources, assignments):
            if any(region.lower() == "global" for regions in cache.values() for region in regions):
                raise ValidationError("A global bucket reached a published cache")
        self.evidence("resources-" + phase, resources)
        self.evidence("assignments-" + phase, assignments)
        receipt.update(resources_sha256=digest(resources), assignments_sha256=digest(assignments))
        for source, info in self.state["sources"].items():
            started_at = datetime.now(UTC).isoformat()
            sub = info["subscription"]
            bucket = resources.get(sub, {}).get(self.config["region"], {})
            if info["kind"] != "regional" and not globals_expected:
                if source.lower() in bucket:
                    raise ValidationError("Baseline unexpectedly admitted a global fixture")
                receipt["rejected_globals"].append(source.lower())
                continue
            if source.lower() not in bucket:
                raise ValidationError("Runtime discovery has not placed the source")
            config_id = assignments[sub][self.config["region"]]["resources"][source.lower()]
            destination = (
                self.rg(sub, self.config["control_plane_group"])
                + f"/providers/Microsoft.Storage/storageAccounts/ddlogstorage{config_id}"
            )
            storage = self.az(["resource", "show", "--ids", destination])
            if storage["location"].lower() != self.config["region"]:
                raise ValidationError("Destination differs from the physical control-plane region")
            categories = self.az(
                [
                    "monitor",
                    "diagnostic-settings",
                    "categories",
                    "list",
                    "--subscription",
                    sub,
                    "--resource",
                    source,
                ]
            )
            settings = self.az(
                [
                    "monitor",
                    "diagnostic-settings",
                    "list",
                    "--subscription",
                    sub,
                    "--resource",
                    source,
                ]
            )
            settings = settings.get("value", []) if isinstance(settings, dict) else settings
            owned = [s for s in settings if s["name"].lower() == self.state["setting_name"]]
            if len(owned) != 1 or owned[0].get("storageAccountId", "").lower() != destination.lower():
                raise ValidationError("Actual runtime-owned diagnostic setting is absent or misrouted")
            self.evidence(
                "setting-" + phase + "-" + digest(source)[:12],
                {
                    "source": source,
                    "destination": destination,
                    "categories": categories,
                    "setting": owned[0],
                },
            )
            marker = f"{self.run_id}-{phase}-{uuid.uuid4().hex}"
            probe_window = None
            if info["kind"] == "tm":
                probe_window = self.probes(source, info, storage["name"])
                marker = info["endpoint_name"]
                started_at = probe_window["down_requested_at"]
            self.observe_blob_and_datadog(
                source,
                storage["name"],
                sub,
                marker,
                started_at,
                info["kind"] == "tm",
                probe_window,
            )
            suffix = digest(marker + started_at)[:12]
            blob_key, datadog_key = "blob-" + suffix, "datadog-" + suffix
            blob = self.state["evidence"].get(blob_key, {})
            datadog = self.state["evidence"].get(datadog_key, {})
            if (
                blob.get("source") != source
                or blob.get("marker") != marker
                or blob.get("stimulus_started_at") != started_at
                or not blob.get("proofs")
                or datadog.get("source") != source
                or datadog.get("marker") != marker
                or not datadog.get("event_ids")
                or blob.get("probe_window") != probe_window
                or datadog.get("probe_window") != probe_window
            ):
                raise ValidationError("Delivery lacks matched source export and ingested-event receipts")
            setting_key = "setting-" + phase + "-" + digest(source)[:12]
            receipt["sources"].append(
                {
                    "source": source.lower(),
                    "subscription": sub,
                    "kind": info["kind"],
                    "destination": destination.lower(),
                    "stimulus_started_at": started_at,
                    "marker": marker,
                    "observations": [
                        {"key": key, "sha256": digest(self.state["evidence"][key])}
                        for key in (setting_key, blob_key, datadog_key)
                    ],
                }
            )
        if not receipt["sources"]:
            raise ValidationError("Delivery has no included source observations")
        receipt.update(complete=True, completed_at=datetime.now(UTC).isoformat())
        self.evidence("delivery-" + phase, receipt)

    def probes(self, source: str, info: dict[str, Any], account: str) -> dict[str, str]:
        window = {}

        def status(expected: str) -> bool:
            self.observe_delivery_progress()
            result = self.az(
                [
                    "network",
                    "traffic-manager",
                    "endpoint",
                    "show",
                    "--subscription",
                    info["subscription"],
                    "--resource-group",
                    info["group"],
                    "--profile-name",
                    info["name"],
                    "--name",
                    info["endpoint_name"],
                    "--type",
                    "externalEndpoints",
                ]
            )
            return result.get("endpointMonitorStatus") == expected

        for path, expected, phase in (
            ("/missing", "Degraded", "priming_down"),
            ("/health", "Online", "initial_online"),
            ("/missing", "Degraded", "down"),
            ("/health", "Online", "up"),
        ):
            window[phase + "_requested_at"] = datetime.now(UTC).isoformat()
            self.mutate(
                ("Prime Traffic Manager probe " if phase == "priming_down" else "Traffic Manager probe ") + path,
                source,
                [
                    "network",
                    "traffic-manager",
                    "profile",
                    "update",
                    "--subscription",
                    info["subscription"],
                    "--resource-group",
                    info["group"],
                    "--name",
                    info["name"],
                    "--path",
                    path,
                ],
            )
            self.wait(
                lambda expected=expected: status(expected),
                self.config["deadlines"]["export"],
            )
            window[phase + "_observed_at"] = datetime.now(UTC).isoformat()
            if phase in {"initial_online", "down"}:
                wanted = "Down" if phase == "down" else "Up"
                since = window[phase + "_requested_at"]

                def export_ready(since: str = since, wanted: str = wanted) -> bool:
                    cutoff = {
                        "down_requested_at": since,
                        "up_requested_at": datetime.now(UTC).isoformat() if wanted == "Down" else since,
                    }
                    for metadata, text in self.exported_blobs(source, account, info["subscription"]):
                        records = [
                            record
                            for record in probe_records(text, source, info["endpoint_name"], cutoff)
                            if record["status"] == wanted
                        ]
                        if records:
                            self.evidence(
                                "export-ready-" + wanted.lower() + "-" + digest(source + since)[:12],
                                {
                                    "source": source,
                                    "endpoint": info["endpoint_name"],
                                    "account": account,
                                    "status": wanted,
                                    "not_before": since,
                                    "export": {**metadata, "records": records},
                                    "observed_at": datetime.now(UTC).isoformat(),
                                },
                            )
                            return True
                    return False

                with self.storage_auth(info["subscription"], self.config["control_plane_group"], account):
                    self.wait(export_ready, self.config["deadlines"]["export"])
        self.evidence(
            "probe-" + digest(source + window["up_requested_at"])[:12],
            {
                "source": source,
                "endpoint": info["endpoint_name"],
                "transitions": ["Online", "Degraded", "Online"],
                **window,
                "observed_online_at": datetime.now(UTC).isoformat(),
            },
        )
        return window

    def observe_delivery_progress(self) -> None:
        """Retain acknowledgements while export/ingestion waits outlive cursor retention."""
        if time.monotonic() >= getattr(self, "_next_delivery_buffer_observation", 0):
            self.observe_buffers("delivery-progress")
            self._next_delivery_buffer_observation = time.monotonic() + 300

    def exported_blobs(self, source: str, account: str, sub: str) -> Iterator[tuple[dict[str, str], str]]:
        self.observe_delivery_progress()
        common = ["--subscription", sub, "--account-name", account, "--auth-mode", "key"]
        containers = self.az(["storage", "container", "list", *common])
        for container in containers:
            if not container["name"].startswith("insights-logs-"):
                continue
            blobs = self.az(
                [
                    "storage",
                    "blob",
                    "list",
                    *common,
                    "--container-name",
                    container["name"],
                    "--prefix",
                    "resourceId=" + source.upper(),
                    "--num-results",
                    "*",
                ]
            )
            for blob in blobs:
                with tempfile.TemporaryDirectory(dir=self.root) as tmp:
                    path = Path(tmp) / "export.json"
                    self.az(
                        [
                            "storage",
                            "blob",
                            "download",
                            *common,
                            "--container-name",
                            container["name"],
                            "--name",
                            blob["name"],
                            "--file",
                            str(path),
                            "--overwrite",
                            "true",
                        ]
                    )
                    yield (
                        {"container": container["name"], "blob": blob["name"], "sha256": file_digest(path)},
                        path.read_text(),
                    )

    def observe_blob_and_datadog(
        self,
        source: str,
        account: str,
        sub: str,
        marker: str,
        started_at: str,
        probe: bool,
        probe_window: dict[str, str] | None = None,
    ) -> None:
        if probe and probe_window is None:
            raise ValidationError("Traffic Manager delivery requires induced transition cutoffs")
        requested_at = datetime.fromisoformat(started_at.replace("Z", "+00:00"))
        if requested_at.tzinfo is None or requested_at > datetime.now(UTC):
            raise ValidationError("Delivery stimulus cutoff must be an observed timezone-aware past timestamp")
        observed_statuses: set[str] = set()
        blob_proofs: dict[str, dict[str, Any]] = {}
        current_records: list[dict[str, str]] = []
        required_tags = {
            "forwarder:lfo",
            "control_plane_id:" + self.state["control_plane_id"],
            "config_id:" + account.removeprefix("ddlogstorage"),
        }
        stimulus: dict[str, Any] | None = None
        stimulus_key = "stimulus-" + digest(marker + started_at)[:12]
        if not probe:
            stimulus = {
                "source": source,
                "marker": marker,
                "started_at": started_at,
                "host": self.state["sources"][source]["host"],
                "attempts": [],
            }

        def matches(text: str) -> bool:
            nonlocal current_records
            current_records = []
            if marker not in text:
                return False
            if not probe:
                return True
            current_records = probe_records(text, source, marker, probe_window or {})
            observed_statuses.update(record["status"] for record in current_records)
            return bool(current_records)

        def blob_arrived() -> bool:
            if stimulus is not None:
                attempt: dict[str, Any] = {"requested_at": datetime.now(UTC).isoformat(), "succeeded": None}
                stimulus["attempts"].append(attempt)
                self.evidence(stimulus_key, copy.deepcopy(stimulus))
                attempt["succeeded"] = self.http(stimulus["host"], "/marker/" + marker)
                attempt["completed_at"] = datetime.now(UTC).isoformat()
                self.evidence(stimulus_key, copy.deepcopy(stimulus))
                if not attempt["succeeded"]:
                    return False
            for metadata, text in self.exported_blobs(source, account, sub):
                if matches(text):
                    blob_proofs[digest([metadata["container"], metadata["blob"], metadata["sha256"]])] = {
                        **metadata,
                        "records": current_records,
                    }
            if blob_proofs and (not probe or observed_statuses == {"Down", "Up"}):
                observed_at = datetime.now(UTC)
                self.evidence(
                    "blob-" + digest(marker + started_at)[:12],
                    {
                        "source": source,
                        "account": account,
                        "marker": marker,
                        "probe_window": probe_window,
                        "proofs": list(blob_proofs.values()),
                        "stimulus_started_at": started_at,
                        "stimulus": copy.deepcopy(stimulus),
                        "observed_at": observed_at.isoformat(),
                        "observed_export_latency_seconds": (observed_at - requested_at).total_seconds(),
                    },
                )
                return True
            return False

        with self.storage_auth(sub, self.config["control_plane_group"], account):
            self.wait(blob_arrived, self.config["deadlines"]["export"])

        def datadog_arrived() -> bool:
            self.observe_delivery_progress()
            payload: dict[str, Any] = {
                "filter": {
                    "from": started_at,
                    "to": "now",
                    "query": f'*:"{marker}" ' + " ".join(sorted(required_tags)),
                },
                "page": {"limit": 100},
            }
            records = []
            event_ids = []
            visited = set()
            origins = {(proof["container"], proof["blob"]) for proof in blob_proofs.values()}
            for _ in range(100):
                result = self.datadog_search(payload)
                for item in result["data"]:
                    event_id = item.get("id")
                    if not isinstance(event_id, str) or not delivery_event_matches(
                        item, marker, required_tags, origins
                    ):
                        continue
                    if probe:
                        matched = probe_records(item, source, marker, probe_window or {})
                        records.extend({**record, "event_id": event_id} for record in matched)
                        if matched:
                            event_ids.append(event_id)
                    else:
                        event_ids.append(event_id)
                cursor = result.get("meta", {}).get("page", {}).get("after")
                if not cursor:
                    break
                if cursor in visited:
                    raise ValidationError("Datadog observation pagination repeated a cursor")
                visited.add(cursor)
                payload["page"]["cursor"] = cursor
            else:
                raise ValidationError("Datadog observation pagination did not complete")
            enough = {record["status"] for record in records} == {"Down", "Up"} if probe else bool(event_ids)
            if enough:
                self.evidence(
                    "datadog-" + digest(marker + started_at)[:12],
                    {
                        "source": source,
                        "marker": marker,
                        "event_ids": sorted(set(event_ids)),
                        "forwarder_tags": sorted(required_tags),
                        "blob_proofs_sha256": digest(list(blob_proofs.values())),
                        "records": records,
                        "probe_window": probe_window,
                        "observed_at": datetime.now(UTC).isoformat(),
                    },
                )
            return enough

        self.wait(datadog_arrived, self.config["deadlines"]["export"])

    def capture_bootstrap_registry(self) -> None:
        key = "bootstrap-registry-resolution"
        self.evidence(key, {"complete": False})
        bootstrap = self.state["evidence"].get("bootstrap-artifacts-baseline", {})
        if not self.state.get("paused") or bootstrap.get("observation_complete") is not True:
            raise ValidationError(
                "Bootstrap registry observation requires completed bootstrap metadata and paused writers"
            )
        registry = self.config.get("bootstrap_registry", DEFAULT_BOOTSTRAP_REGISTRY)
        updater = "deployer" if self.config["mode"] == "fa" else "deployer-caj"
        images = []
        for component in (updater, "forwarder", "resources-task", "scaling-task", "diagnostic-settings-task"):
            reference = registry + "/" + component + ":latest"
            observed = registry_manifest_digest(reference)
            task = component.replace("-", "_")
            if task in TASKS and self.config["mode"] == "caj":
                baseline = self.config["baseline"]["images"][task]
                if baseline != registry + "/" + component + "@" + observed:
                    raise ValidationError("Bootstrap task tag differs from the sealed immutable baseline")
            images.append({"reference": reference, "manifest_digest": observed})
        self.evidence(
            key,
            {
                "complete": True,
                "run_id": self.run_id,
                "config_digest": self.state["config_digest"],
                "observed_at": datetime.now(UTC).isoformat(),
                "images": images,
                "collector_sha256": HARNESS_SHA256,
                "bootstrap_sha256": digest(bootstrap),
                "runtime_pull_digest_proven": False,
                "scope": "Post-bootstrap registry tag resolution and raw manifest hash verification; not the digest pulled by an execution",
            },
        )

    def capture_periodic_artifacts(self) -> None:
        key = "periodic-candidate-artifacts"
        self.evidence(key, {"complete": False})
        window = self.state["evidence"].get("periodic-candidate-window", {})
        if (
            not self.state.get("paused")
            or window.get("run_id") != self.run_id
            or window.get("config_digest") != self.state["config_digest"]
            or self.state["evidence"].get("staged-candidate", {}).get("artifacts") != self.config["candidate"]
        ):
            raise ValidationError("Periodic observation requires paused writers and the candidate schedule window")
        since = window["started_at"]
        started = datetime.fromisoformat(since)
        self.wait_for_quiescence()
        observations = []
        for task in TASKS:
            artifact = self.controlled_task_artifact(task, "candidate")
            executions = []
            installed = None
            if self.config["mode"] == "caj":
                for execution in self.job_executions(artifact["id"]):
                    properties = execution.get("properties") or {}
                    if datetime.fromisoformat(properties["startTime"].replace("Z", "+00:00")) < started:
                        continue
                    executions.append(self.controlled_execution_artifact(execution, artifact))
                if not executions:
                    raise ValidationError("Candidate task has no successful scheduled execution: " + task)
            else:
                installed = self.verify_function_bytes(artifact["id"], task, self.artifact("candidate", "zips", task))
                if installed["package_sha256"] != self.config["candidate"]["zips"][task]["sha256"]:
                    raise ValidationError("Scheduled Function App package differs from the candidate")
            records = self.task_telemetry(task, since)
            if not records:
                raise ValidationError("Candidate task has no scheduled runtime telemetry: " + task)
            if self.controlled_task_artifact(task, "candidate") != artifact:
                raise ValidationError("Scheduled task artifact changed during observation")
            observations.append(
                {
                    "task": task,
                    "runtime_artifact": artifact,
                    "executions": executions,
                    "installed": installed,
                    "runtime_records": records,
                }
            )
        self.wait_for_quiescence()
        self.evidence(
            key,
            {
                "complete": True,
                "run_id": self.run_id,
                "config_digest": self.state["config_digest"],
                "collector_sha256": HARNESS_SHA256,
                "window_sha256": digest(window),
                "observations": observations,
                "scope": "Candidate schedule window before filter-controlled runs; configured immutable task artifacts, actual executions, unchanged principals and runtime error checks",
            },
        )

    def complete_scenario_observations(self) -> None:
        key = "scenario-observations"
        self.evidence(key, {"complete": False})
        evidence = self.state["evidence"]
        scenario = self.config["scenario"]
        expected_phase = "recovery-observed" if scenario == "recovery" else "delivery-observed"
        if not self.state.get("paused") or self.state["phase"] != expected_phase:
            raise ValidationError("Scenario completion requires its final paused observation boundary")
        required = {
            "bootstrap-artifacts-baseline": "observation_complete",
            "bootstrap-console-baseline": "artifact_permission_denial_observed",
            "bootstrap-registry-resolution": "complete",
            "periodic-candidate-artifacts": "complete",
            "mixed-case-environment": "state",
            **{
                "filter-result-" + label: "completed"
                for label in (
                    "provider-excluded",
                    "provider-reincluded",
                    "mixed-case-tag-excluded",
                    "mixed-case-reincluded",
                )
            },
        }
        phases = ["baseline", "candidate", "late", "filters-reincluded"]
        if scenario == "fresh":
            required.update(
                {
                    "fresh-initial-run": "observed_before_periodic_writers",
                    "bootstrap-artifacts-candidate": "observation_complete",
                    "bootstrap-console-candidate": "artifact_permission_denial_observed",
                }
            )
        if scenario == "recovery":
            phases.append("recovery")
            required["recovery-observed"] = "discovery_then_scaling_then_diagnostics"
            for label in ("exports-stopped", "drain-accepted", "delayed-buffer-rehearsal"):
                if not evidence.get(label):
                    raise ValidationError("Scenario lacks recovery observations: " + label)
        required.update({"delivery-" + phase: "complete" for phase in phases})
        required.update({"forwarder-artifacts-" + phase: "complete" for phase in ("baseline", "filters-reincluded")})
        if scenario == "recovery":
            required["forwarder-artifacts-recovery"] = "complete"
        artifact_phases = ["candidate", *(["recovery"] if scenario == "recovery" else [])]
        required.update({"qa-" + phase: "complete" for phase in artifact_phases})
        for name, field in required.items():
            expected = "Succeeded" if name == "mixed-case-environment" else True
            if evidence.get(name, {}).get(field) != expected:
                raise ValidationError("Scenario observation is incomplete: " + name)
        for phase in ["baseline", *(["candidate"] if scenario == "fresh" else [])]:
            if evidence["bootstrap-console-" + phase].get("available") is not True:
                raise ValidationError("Scenario bootstrap console observation is unavailable")
        for phase in phases:
            receipt = evidence["delivery-" + phase]
            if receipt.get("run_id") != self.run_id or receipt.get("config_digest") != self.state["config_digest"]:
                raise ValidationError("Delivery observation belongs to another run or configuration")
        for phase in ["baseline", *artifact_phases]:
            if evidence.get("staged-" + phase, {}).get("artifacts") != self.config[phase]:
                raise ValidationError("Scenario staged artifact differs from its sealed configuration")
        for phase in artifact_phases:
            if evidence["qa-" + phase].get("source_revision") != self.config[phase]["revision"]:
                raise ValidationError("Scenario QA source differs from its rehearsed artifact")
        if not evidence.get("grants-baseline") or evidence.get("grants-acceptance") != evidence["grants-baseline"]:
            raise ValidationError("Scenario lacks its unchanged final runtime identity and grant comparison")
        self.evidence(
            key,
            {
                "complete": True,
                "run_id": self.run_id,
                "config_digest": self.state["config_digest"],
                "collector_sha256": HARNESS_SHA256,
                "mode": self.config["mode"],
                "scenario": scenario,
                "artifact_phases_rehearsed": artifact_phases,
                "completed_at": datetime.now(UTC).isoformat(),
                "receipts": {name: value for name, value in evidence.items() if name != key},
                "release_ready": False,
                "teardown_verified": False,
                "native_first_bootstrap_candidate_distribution_proven": False,
                "mutable_image_runtime_pull_digest_proven": False,
                "scope": "One scenario's controlled functional observations before teardown; no full matrix, native first-bootstrap distribution or wider promotion claim",
            },
        )

    def verify(self) -> None:
        self.context()
        resume_fresh = self.config["scenario"] == "fresh" and (
            self.state["phase"] == "fresh-transition"
            or (
                self.state["phase"] == "cleanup-failed"
                and "exports-baseline" in self.state["evidence"]
                and bool(set(self.state.get("cleanup_holds", {})) & {"fresh-reset", "fresh-replay"})
            )
        )
        if self.state["phase"] != "baseline" and not resume_fresh:
            raise ValidationError("Verify requires a completely installed baseline")
        if not resume_fresh:
            self.delivery("baseline", globals_expected=False)
            self.state["phase"] = "candidate-transition"
            self.save()
            self.pause()
            self.capture_bootstrap_registry()
            self.capture_forwarder_artifacts("baseline")
            self.capture_exports("baseline")
        else:
            self.state["phase"] = "fresh-transition"
            self.save()
        if self.config["scenario"] == "fresh":
            self.fresh_replay()
        else:
            self.stage_tasks("candidate")
        self.capture_grants("candidate")
        self.run_task_once("resources_task", "candidate-discovery", phase="candidate")
        placed = self.cache("resources.json")
        if any(region.lower() == "global" for regions in placed.values() for region in regions):
            raise ValidationError("Controlled discovery published a global bucket")
        if not all(
            placed.get(info["subscription"], {}).get(self.config["region"], {}).get(source.lower(), {}).get("include")
            is True
            for source, info in self.state["sources"].items()
        ):
            raise ValidationError("Controlled discovery did not publish the expected sources")
        self.run_task_once("scaling_task", "candidate-scaling-first", phase="candidate")
        self.run_task_once("scaling_task", "candidate-scaling-second", phase="candidate")
        assignments = self.cache("assignments.json")
        if not all(
            assignments.get(info["subscription"], {})
            .get(self.config["region"], {})
            .get("resources", {})
            .get(source.lower())
            for source, info in self.state["sources"].items()
        ):
            raise ValidationError("Controlled scaling did not assign the expected sources")
        baseline = (
            self.state["evidence"]["fresh-initial-run"]["assignments"]
            if self.config["scenario"] == "fresh"
            else self.state["evidence"]["assignments-baseline"]
        )
        if any(
            assignments[info["subscription"]][self.config["region"]]["resources"].get(source.lower())
            != baseline[info["subscription"]][self.config["region"]]["resources"].get(source.lower())
            for source, info in self.state["sources"].items()
            if info["kind"] == "regional"
        ):
            raise ValidationError("Candidate scaling changed an established regional assignment")
        self.run_task_once("diagnostic_settings_task", "candidate-diagnostics", phase="candidate")
        if not self.routes_ready(globals_expected=True):
            raise ValidationError("Controlled diagnostics did not install the expected exports")
        self.evidence(
            "periodic-candidate-window",
            {
                "started_at": datetime.now(UTC).isoformat(),
                "run_id": self.run_id,
                "config_digest": self.state["config_digest"],
            },
        )
        self.resume_periodic()

        # Poll discovery without treating task success as forwarding evidence.
        def discovered() -> bool:
            resources = self.cache("resources.json")
            return all(
                source.lower() in resources.get(info["subscription"], {}).get(self.config["region"], {})
                for source, info in self.state["sources"].items()
            )

        self.wait(discovered, self.config["deadlines"]["export"])
        self.delivery("candidate", globals_expected=True)
        regional = next(info for info in self.state["sources"].values() if info["kind"] == "regional")
        self.traffic_manager(self.sub_b, self.config["fixture_groups"][1], regional["host"], "late")
        self.wait(discovered, self.config["deadlines"]["export"])
        self.delivery("late", globals_expected=True)
        self.observe_buffers("candidate-before-filters")
        self.pause(finish_running=True)
        self.capture_periodic_artifacts()
        self.exercise_filters()
        self.pause()
        self.capture_forwarder_artifacts("filters-reincluded")
        self.capture_grants("final")
        # A successful delivery is necessary but insufficient for the full release matrix.
        self.state["phase"] = "delivery-observed"
        self.save()
        if self.config["scenario"] == "recovery":
            self.recover()
            self.capture_forwarder_artifacts("recovery")
        self.qa()
        self.verify_staged_tasks("recovery" if self.config["scenario"] == "recovery" else "candidate")
        self.capture_grants("acceptance")
        self.wait_for_quiescence()
        self.complete_scenario_observations()

    def rest_url(self, resource_id: str, api_version: str) -> str:
        if not resource_id.startswith("/") or "?" in resource_id or "#" in resource_id:
            raise ValidationError("Expected an exact ARM resource ID")
        return self.cloud["endpoints"]["resourceManager"].rstrip("/") + resource_id + "?api-version=" + api_version

    def deployment_tree(
        self,
        deployment_id: str,
        visited: set[str] | None = None,
        incomplete: list[str] | None = None,
        disposed_deployments: set[str] | None = None,
    ) -> None:
        root_walk = incomplete is None
        incomplete = [] if incomplete is None else incomplete
        visited = set() if visited is None else visited
        if deployment_id.lower() in visited:
            return
        visited.add(deployment_id.lower())
        deployments = self.state.setdefault("deployments", [])
        targets = self.state.setdefault("deployment_targets", [])
        if deployment_id not in deployments:
            self.state["deployment_reconciled"] = False
            deployments.append(deployment_id)
            self.save()
        try:
            detail = self.az(
                [
                    "rest",
                    "--method",
                    "get",
                    "--url",
                    self.rest_url(deployment_id, "2022-09-01"),
                ]
            )
            correlation = detail["properties"].get("correlationId")
            if correlation:
                correlations = self.state.setdefault("deployment_correlations", [])
                if correlation not in correlations:
                    correlations.append(correlation)
                    self.save()
        except CLIError as exc:
            if exc.category == "not-found" and deployment_id.lower() in (disposed_deployments or set()):
                return
            incomplete.append(deployment_id)
        url = self.rest_url(deployment_id + "/operations", "2022-09-01")
        while url:
            if not url.startswith(self.cloud["endpoints"]["resourceManager"].rstrip("/") + "/"):
                raise ValidationError("Deployment pagination left the recorded ARM endpoint")
            try:
                page = self.az(["rest", "--method", "get", "--url", url])
            except CLIError:
                incomplete.append(deployment_id)
                break
            for operation in page.get("value", []):
                properties = operation.get("properties", {})
                target = properties.get("targetResource", {})
                resource_id = target.get("id")
                if not resource_id:
                    continue
                if not any(
                    resource_id.lower().startswith("/subscriptions/" + sub.lower() + "/")
                    for sub in self.config["subscriptions"]
                ):
                    raise ValidationError("Installer operation left the recorded subscriptions")
                if (
                    properties.get("provisioningOperation") == "Create"
                    and properties.get("provisioningState") == "Succeeded"
                    and resource_id not in targets
                ):
                    targets.append(resource_id)
                    self.save()
                if target.get("resourceType", "").lower() == "microsoft.resources/deployments":
                    self.deployment_tree(resource_id, visited, incomplete, disposed_deployments)
            url = page.get("nextLink")
        if root_walk and incomplete:
            raise ValidationError("Incomplete deployment provenance: " + ", ".join(sorted(set(incomplete))))

    def group_owned(self, target: str, record: dict[str, Any]) -> bool:
        group = self.az(
            [
                "group",
                "show",
                "--subscription",
                target.split("/")[2],
                "--name",
                target.split("/")[-1],
            ]
        )
        if not record.get("installer"):
            return (group.get("tags") or {}).get("lfo_validation_run") == self.run_id
        # Installer groups carry no owner tag. Verify the latest successful write
        # against this run's actual nested deployment correlations before touching them.
        starts = [
            operation["started"]
            for operation in self.state["operations"]
            if operation["target"] == self.state.get("root_deployment")
        ]
        if not starts:
            return False
        events = self.az(
            [
                "monitor",
                "activity-log",
                "list",
                "--subscription",
                target.split("/")[2],
                "--resource-id",
                target,
                "--start-time",
                min(starts),
                "--max-events",
                "1000",
            ]
        )
        if len(events) >= 1000:
            raise ValidationError("Current group ownership history may be truncated")
        writes = [
            event
            for event in events
            if event.get("resourceId", "").lower() == target.lower()
            and event.get("operationName", {}).get("value", "").lower()
            == "microsoft.resources/subscriptions/resourcegroups/write"
            and event.get("status", {}).get("value") == "Succeeded"
        ]
        if not writes:
            return False
        latest = max(writes, key=lambda event: event["eventTimestamp"])
        return latest.get("correlationId") in self.state.get("deployment_correlations", [])

    def reconcile_group_create(self, target: str, record: dict[str, Any]) -> bool:
        if record["confirmed"]:
            return True
        operations = [
            o for o in self.state["operations"] if o["target"] == target and o["label"] == "create fixture group"
        ]
        if not operations:
            return False
        group = self.az(
            [
                "group",
                "show",
                "--subscription",
                target.split("/")[2],
                "--name",
                target.split("/")[-1],
            ]
        )
        if (group.get("tags") or {}).get("lfo_validation_run") != self.run_id:
            return False
        events = self.az(
            [
                "monitor",
                "activity-log",
                "list",
                "--subscription",
                target.split("/")[2],
                "--resource-id",
                target,
                "--start-time",
                operations[-1]["started"],
                "--max-events",
                "1000",
            ]
        )
        if len(events) >= 1000:
            raise ValidationError("Group creation provenance may be truncated")
        for event in events:
            if (
                event.get("resourceId", "").lower() == target.lower()
                and event.get("operationName", {}).get("value", "").lower()
                == "microsoft.resources/subscriptions/resourcegroups/write"
                and event.get("status", {}).get("value") == "Succeeded"
                and event.get("caller", "").lower() == self.config["operator"]["name"].lower()
            ):
                record["confirmed"] = True
                record["create_event_id"] = event["eventDataId"]
                self.save()
                return True
        return False

    def cancel_deployments(self) -> None:
        root = self.state.get("root_deployment")
        if not root:
            return
        reconciled_before = bool(self.state.get("deployment_reconciled"))
        reconciled_deployments_before = {value.lower() for value in self.state.get("deployments", [])}
        correlations_before = {value.lower() for value in self.state.get("deployment_correlations", [])}
        disposed_scopes = []
        if reconciled_before and correlations_before:
            targets = {target.lower() for target in self.state.get("deployment_targets", [])}
            for group in self.group_ids():
                record = self.state["groups"].get(group)
                created = (
                    record is not None
                    and record.get("absent_before")
                    and (record.get("confirmed") or (record.get("installer") and group.lower() in targets))
                )
                deleted = any(
                    operation["target"].lower() == group.lower()
                    and operation["label"] == "delete owned group"
                    and operation["status"] in {"intent", "uncertain", "complete"}
                    for operation in self.state["operations"]
                )
                if created and deleted and not self.exists(group):
                    disposed_scopes.append(group.lower())
        deadline = time.monotonic() + self.config["deadlines"]["delete"]
        previous: set[str] | None = None
        while time.monotonic() < deadline:
            same_history = reconciled_before and bool(correlations_before)
            disposed_deployments = set()
            # Cancel the root before expanding it, then recursively stop child work.
            deployments = list(dict.fromkeys([root, *self.state.get("deployments", [])]))
            for deployment in deployments:
                url = self.rest_url(deployment, "2022-09-01")
                try:
                    result = self.az(["rest", "--method", "get", "--url", url])
                except CLIError as exc:
                    if exc.category == "not-found":
                        scope_deleted = any(deployment.lower().startswith(group + "/") for group in disposed_scopes)
                        metadata_deleted = any(
                            operation["target"].lower() == deployment.lower()
                            and operation["label"] == "delete owned deployment record"
                            for operation in self.state["operations"]
                        )
                        retired = deployment.lower() in reconciled_deployments_before and (
                            scope_deleted or metadata_deleted
                        )
                        same_history = same_history and retired
                        if reconciled_before and correlations_before and retired:
                            disposed_deployments.add(deployment.lower())
                        continue
                    raise
                correlation = result["properties"].get("correlationId")
                correlation = correlation.lower() if isinstance(correlation, str) else None
                if reconciled_before and correlation not in correlations_before:
                    raise ValidationError(
                        "Previously reconciled deployment changed correlation; retain its effects: " + deployment
                    )
                if result["properties"]["provisioningState"] not in TERMINAL:
                    self.state["deployment_reconciled"] = False
                    self.save()
                    reconciled_before = False
                    same_history = False
                    disposed_scopes = []
                    disposed_deployments = set()
                    self.mutate(
                        "cancel owned deployment",
                        deployment,
                        [
                            "rest",
                            "--method",
                            "post",
                            "--url",
                            self.rest_url(deployment + "/cancel", "2022-09-01"),
                        ],
                    )
                    self.wait(
                        lambda url=url: self.az(["rest", "--method", "get", "--url", url])["properties"][
                            "provisioningState"
                        ]
                        in TERMINAL,
                        max(1, int(deadline - time.monotonic())),
                    )
            if same_history and len(disposed_scopes) == len(self.group_ids()):
                self.evidence(
                    "disposed-deployment-scopes",
                    {
                        "root": root,
                        "groups": disposed_scopes,
                        "correlations": sorted(correlations_before),
                        "observed_at": datetime.now(UTC).isoformat(),
                        "basis": "previous complete reconciliation, matching terminal deployments, recorded deletion intents and authoritative group absence",
                    },
                )
                return
            incomplete = None
            try:
                if disposed_deployments and reconciled_before:
                    self.deployment_tree(root, disposed_deployments=disposed_deployments)
                else:
                    self.deployment_tree(root)
            except ValidationError as exc:
                incomplete = str(exc)
            if reconciled_before and not self.state.get("deployment_reconciled"):
                reconciled_before = False
                disposed_scopes = []
            current = set(self.state.get("deployments", []))
            if current == previous:
                if incomplete:
                    raise ValidationError(incomplete)
                self.state["deployment_reconciled"] = True
                self.save()
                return
            previous = current
        raise ValidationError("Nested ARM deployments did not reach a stable terminal boundary")

    def resolve_absent_grant(self, target: str) -> None:
        for operation in self.state["operations"]:
            if (
                operation["target"].lower() == target.lower()
                and operation["label"] in {"delete owned assignment", "delete owned custom role"}
                and operation["status"] in {"intent", "uncertain"}
            ):
                operation["status"] = "resolved-by-absence"
                operation["finished"] = datetime.now(UTC).isoformat()
        self.save()

    def delete_grants(self) -> None:
        targets = self.state.get("deployment_targets", [])
        baseline = self.state["evidence"].get("preflight", {}).get("inventories", {})
        existing = {
            item["id"].lower()
            for inventory in baseline.values()
            for kind in ("grants", "roles")
            for item in inventory[kind]
        }
        existing_guids = {
            (kind, item["id"].rsplit("/", 1)[-1].lower())
            for inventory in baseline.values()
            for kind in ("grants", "roles")
            for item in inventory[kind]
        }
        grants = [t for t in targets if "/providers/microsoft.authorization/roleassignments/" in t.lower()]
        roles = [t for t in targets if "/providers/microsoft.authorization/roledefinitions/" in t.lower()]
        for target in [*grants, *roles]:
            if (
                target.lower() in existing
                or (
                    "roles" if target in roles else "grants",
                    target.rsplit("/", 1)[-1].lower(),
                )
                in existing_guids
            ):
                raise ValidationError("Refusing to delete a grant/role that predates this lab")
            try:
                record = self.az(
                    [
                        "rest",
                        "--method",
                        "get",
                        "--url",
                        self.rest_url(target, "2022-04-01"),
                    ]
                )
            except CLIError as exc:
                if exc.category == "not-found":
                    self.resolve_absent_grant(target)
                    continue
                raise
            props = record["properties"]
            if target in roles:
                scopes = props.get("assignableScopes", [])
                cp_scope = self.rg(self.sub_b, self.config["control_plane_group"])
                if (
                    props.get("roleName") != "ContainerAppStartRole" + self.state["control_plane_id"]
                    or [v.lower() for v in scopes] != [cp_scope.lower()]
                    or props.get("permissions")
                    != [
                        {
                            "actions": ["Microsoft.App/jobs/start/action"],
                            "notActions": [],
                            "dataActions": [],
                            "notDataActions": [],
                        }
                    ]
                ):
                    raise ValidationError(
                        "Custom role ownership or permission definition differs from the pinned installer"
                    )
                references = self.az(
                    [
                        "role",
                        "assignment",
                        "list",
                        "--subscription",
                        self.sub_b,
                        "--role",
                        target,
                        "--all",
                        "--include-inherited",
                        "--fill-principal-name",
                        "false",
                        "--fill-role-definition-name",
                        "false",
                    ]
                )
                if references:
                    raise ValidationError("A custom role still has references; retain its scope")
                self.mutate(
                    "delete owned custom role",
                    target,
                    [
                        "role",
                        "definition",
                        "delete",
                        "--subscription",
                        self.sub_b,
                        "--name",
                        target.split("/")[-1],
                        "--scope",
                        scopes[0],
                    ],
                )
            else:
                if props.get("description") != "ddlfo" + self.state["control_plane_id"]:
                    raise ValidationError("Assignment ownership differs from the pinned installer")
                if props.get("principalId", "").lower() not in {
                    v.lower() for v in self.state.get("runtime_principals", {}).values()
                }:
                    raise ValidationError("Assignment principal differs from the recorded runtime identities")
                scope = props.get("scope", "").lower()
                allowed_scopes = ["/subscriptions/" + sub.lower() for sub in self.config["subscriptions"]]
                if scope not in allowed_scopes and not any(
                    scope == group.lower() or scope.startswith(group.lower() + "/")
                    for group in self.installer_group_ids()
                ):
                    raise ValidationError("Assignment scope left the recorded installer targets")
                self.mutate(
                    "delete owned assignment",
                    target,
                    ["role", "assignment", "delete", "--ids", target],
                )
            self.wait(
                lambda target=target: self.rest_absent(self.rest_url(target, "2022-04-01")),
                self.config["deadlines"]["delete"],
            )
            self.resolve_absent_grant(target)

    def source_inventory(self, sub: str) -> dict[str, dict[str, Any]]:
        """Enumerate supported parents and nested IDs independently of filters and caches."""
        if sub not in self.config["subscriptions"]:
            raise ValidationError("Source inventory requires a monitored subscription")
        constants = ast.parse((Path(__file__).resolve().parents[1] / "control_plane/tasks/constants.py").read_text())
        declarations = {
            node.target.id: node.value
            for node in constants.body
            if isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name)
        }
        unnested = declarations["UNNESTED_VALID_RESOURCE_TYPES"]
        if not isinstance(unnested, ast.Call):
            raise ValidationError("Cannot derive supported source inventory from product constants")
        supported = set(ast.literal_eval(unnested.args[0]))
        nested_node = declarations["NESTED_VALID_RESOURCE_TYPES"]
        if not isinstance(nested_node, ast.Dict):
            raise ValidationError("Cannot derive supported nested source inventory")
        nested = ast.literal_eval(nested_node)
        supported.update(nested)
        metadata = {}
        resources = self.az(["resource", "list", "--subscription", sub])
        sources: dict[str, dict[str, Any]] = {}
        for resource in resources:
            kind = resource["type"].lower()
            if kind not in supported:
                continue
            if not resource["id"].lower().startswith("/subscriptions/" + sub + "/"):
                raise ValidationError("Source inventory left its selected subscription")
            parent = {"parent_id": resource["id"], "parent_type": kind, "location": resource.get("location")}
            sources[resource["id"].lower()] = {"id": resource["id"], **parent}
            for child in nested.get(kind, []):
                if kind == "microsoft.storage/storageaccounts":
                    source = resource["id"] + "/" + child + "/default"
                    sources[source.lower()] = {"id": source, **parent}
                    continue
                if kind == "microsoft.cdn/profiles" and resource.get("sku", {}).get("name") in {
                    "Standard_AzureFrontDoor",
                    "Premium_AzureFrontDoor",
                }:
                    continue  # These SKUs have no legacy CDN endpoints collection.
                namespace, parent_type = kind.split("/", 1)
                if namespace not in metadata:
                    provider = self.az(
                        [
                            "provider",
                            "show",
                            "--namespace",
                            namespace,
                            "--subscription",
                            sub,
                        ]
                    )
                    metadata[namespace] = {entry["resourceType"].lower(): entry for entry in provider["resourceTypes"]}
                entry = metadata[namespace].get(parent_type + "/" + child)
                if not entry:
                    raise ValidationError("Missing nested-source API metadata; independent scan incomplete")
                versions = [version for version in entry["apiVersions"] if "preview" not in version.lower()]
                version = entry.get("defaultApiVersion") or (sorted(versions, reverse=True)[0] if versions else None)
                if not version:
                    raise ValidationError("Missing nested-source API version; independent scan incomplete")
                url = self.rest_url(resource["id"] + "/" + child, version)
                visited = set()
                while url:
                    if (
                        not url.startswith(self.cloud["endpoints"]["resourceManager"].rstrip("/") + "/")
                        or url in visited
                    ):
                        raise ValidationError("Invalid source-inventory pagination")
                    visited.add(url)
                    try:
                        page = self.az(["rest", "--method", "get", "--url", url])
                    except CLIError as exc:
                        if exc.category != "not-found" or self.exists(resource["id"]):
                            raise
                        proof = {
                            "resource_id": resource["id"],
                            "observed_at": datetime.now(UTC).isoformat(),
                            "result": "authoritative parent absence",
                        }
                        for record in sources.values():
                            if record["parent_id"].lower() == resource["id"].lower():
                                record["absent_parent"] = proof
                        break
                    for item in page["value"]:
                        if not item["id"].lower().startswith(resource["id"].lower() + "/"):
                            raise ValidationError("Nested source inventory left its parent")
                        sources[item["id"].lower()] = {"id": item["id"], **parent}
                    url = page.get("nextLink")
                if sources[resource["id"].lower()].get("absent_parent"):
                    break
        return sources

    def capture_exports(self, label: str) -> dict[str, Any]:
        if not self.state.get("paused"):
            raise ValidationError("Export inventory requires quiescent writers and updater")
        baseline = self.state["evidence"].get("exports-baseline")
        if label == "baseline" and baseline is not None:
            raise ValidationError("Cannot overwrite the immutable baseline export inventory")
        if label != "baseline" and baseline is None:
            raise ValidationError("Capture the baseline export inventory before later snapshots")
        with self.cleanup_hold("export-inventory", "Owned export inventory has not completed"):
            self.wait_for_quiescence()
            for sub, group in zip((self.sub_a, self.sub_b), self.config["fixture_groups"], strict=True):
                target = self.rg(sub, group)
                record = self.state["groups"].get(target)
                if record is None or not self.group_owned(target, record):
                    raise ValidationError("Fixture ownership changed before export inventory: " + target)
            before = {item["source_id"].lower(): item for item in baseline["sources"]} if baseline else {}
            known = {source.lower(): info for source, info in self.state["sources"].items()}
            assignments = self.cache("assignments.json")
            inventory = {}
            for sub in self.config["subscriptions"]:
                inventory.update(self.source_inventory(sub))
            required = set(known) | {
                source for source, item in before.items() if item["controlled"] or item["current"] is not None
            }
            missing = sorted(
                source for source in required if source not in inventory or inventory[source].get("absent_parent")
            )
            if missing:
                raise ValidationError(
                    "An enrolled or lab source is deleted or missing; retain destinations: " + ", ".join(missing)
                )
            observed = []
            absences = {}
            for source, record in sorted(inventory.items()):
                if record.get("absent_parent"):
                    absences[record["parent_id"].lower()] = record["absent_parent"]
                    continue
                location = record["location"]
                if not isinstance(location, str) or not location:
                    raise ValidationError("Unclassified source location prevents complete global export inventory")
                owner = known.get(source) or known.get(record["parent_id"].lower())
                global_source = location.lower() == "global"
                if source in known and (known[source]["kind"] != "regional") != global_source:
                    raise ValidationError("A fixture source's actual location differs from its claimed kind")
                if not global_source and owner is None:
                    continue
                setting = self.owned_setting(record["id"])
                if setting is not None:
                    if owner is None or setting["name"].lower() != self.state["setting_name"]:
                        raise ValidationError(
                            "An unmatched owned export requires reconciliation before reset or recovery: "
                            + record["id"]
                        )
                    sub = owner["subscription"]
                    config_id = assignments.get(sub, {}).get(self.config["region"], {}).get("resources", {}).get(source)
                    expected = (
                        self.rg(sub, self.config["control_plane_group"])
                        + "/providers/Microsoft.Storage/storageAccounts/ddlogstorage"
                        + str(config_id)
                    )
                    if not config_id or setting.get("storageAccountId", "").lower() != expected.lower():
                        raise ValidationError("Export destination differs from the observed assignment")
                if label == "baseline" and global_source and setting is not None:
                    raise ValidationError("Baseline global rejection is contradicted by an active owned export")
                observed.append(
                    {
                        "source_id": record["id"],
                        "parent_id": record["parent_id"],
                        "location": location,
                        "controlled": owner is not None,
                        "before": before.get(source, {}).get("current"),
                        "current": setting,
                    }
                )
            snapshot = {
                "observed_at": datetime.now(UTC).isoformat(),
                "scope": "supported global sources plus recorded lab sources and their nested IDs",
                "sources": observed,
                "absent_parents": list(absences.values()),
                "complete": True,
            }
            self.evidence("exports-" + label, snapshot)
        return snapshot

    def stop_exports(self, *, all_lab: bool = False) -> dict[str, Any]:
        """Stop reconciled exports; the full-lab scope is reserved for reset and final disposal."""
        if not self.state.get("paused"):
            raise ValidationError("Stopping exports requires quiescent writers and updater")
        self.state["evidence"].pop("drain-accepted", None)
        self.state.setdefault("cleanup_holds", {})["export-drain"] = {
            "since": datetime.now(UTC).isoformat(),
            "reason": "Stopped exports require delayed-write and forwarding drain proof",
        }
        self.save()
        with self.cleanup_hold("export-stop", "Global export reconciliation has not completed"):
            self.wait_for_quiescence()
            snapshot = self.capture_exports("pre-stop")
            if snapshot.get("complete") is not True:
                raise ValidationError("A complete post-quiescence export inventory is required")
            plan = self.state.get("export_stop")
            scope = "owned-lab" if all_lab else "feature-global"
            if plan is not None and (
                plan.get("scope", "feature-global") != scope or (all_lab and plan.get("complete"))
            ):
                if plan.get("complete") is not True:
                    raise ValidationError("Resolve the incomplete export-stop manifest before changing its scope")
                self.state.setdefault("export_stop_history", []).append(plan)
                plan = None
            if plan is None:
                plan = {"snapshot": snapshot, "changes": [], "complete": False, "scope": scope}
                for item in snapshot["sources"]:
                    desired = None if all_lab else item["before"]
                    if (not all_lab and item["location"].lower() != "global") or item["current"] == desired:
                        continue
                    if not item["controlled"]:
                        raise ValidationError("Cannot change an export outside the owned fixture inventory")
                    if all_lab and not any(
                        item["source_id"].lower().startswith(self.rg(sub, group).lower() + "/")
                        for sub, group in zip((self.sub_a, self.sub_b), self.config["fixture_groups"], strict=True)
                    ):
                        raise ValidationError("Full export stopping is restricted to created fixture scopes")
                    for setting in (item["current"], desired):
                        if setting is not None and setting["name"].lower() != self.state["setting_name"]:
                            raise ValidationError("Export name differs from the deployment's exact owned name")
                    plan["changes"].append(
                        {
                            "source_id": item["source_id"],
                            "expected": item["current"],
                            "restore": desired,
                        }
                    )
                # Persist the complete intended change set before the first export mutation.
                self.state["export_stop"] = plan
                self.save()
            else:
                prior_sources = {item["source_id"] for item in plan["snapshot"]["sources"]}
                if prior_sources - {item["source_id"] for item in snapshot["sources"]}:
                    raise ValidationError("A previously inventoried source disappeared; retain destinations")
                for item in snapshot["sources"]:
                    if item["source_id"] not in prior_sources and item["current"] is not None:
                        raise ValidationError("A newly observed owned export requires reconciliation")
            for sub, group in zip((self.sub_a, self.sub_b), self.config["fixture_groups"], strict=True):
                target = self.rg(sub, group)
                record = self.state["groups"].get(target)
                if record is None or not self.group_owned(target, record):
                    raise ValidationError("Fixture ownership changed before stopping exports: " + target)
            for change in plan["changes"]:
                source = change["source_id"]
                actual = self.owned_setting(source)
                if actual == change["restore"]:
                    continue  # A previous attempt may have committed before its response was lost.
                if actual != change["expected"]:
                    raise ValidationError("Export changed after inventory; retain destinations: " + source)
                selected = actual if actual is not None else change["restore"]
                if selected is None:
                    raise ValidationError("Export change lacks a setting name")
                name = selected["name"]
                setting_id = source + "/providers/Microsoft.Insights/diagnosticSettings/" + name
                if change["restore"] is None:
                    self.mutate(
                        "stop inventoried feature export",
                        setting_id,
                        [
                            "monitor",
                            "diagnostic-settings",
                            "delete",
                            "--resource",
                            source,
                            "--subscription",
                            source.split("/")[2],
                            "--name",
                            name,
                        ],
                    )
                else:
                    # These are the writable properties of the pinned Monitor API. Reject unknown fields
                    # rather than silently dropping part of a saved customer setting during restoration.
                    writable = {
                        "storageAccountId",
                        "serviceBusRuleId",
                        "workspaceId",
                        "eventHubAuthorizationRuleId",
                        "eventHubName",
                        "metrics",
                        "logs",
                        "logAnalyticsDestinationType",
                        "marketplacePartnerId",
                    }
                    saved = change["restore"]
                    if saved.keys() - writable - {"id", "name", "type", "systemData"}:
                        raise ValidationError("Saved export contains unrecognized properties; retain destinations")
                    payload = {"properties": {key: value for key, value in saved.items() if key in writable}}
                    with tempfile.TemporaryDirectory(dir=self.root) as directory:
                        path = Path(directory) / "restore.json"
                        atomic_json(path, payload)
                        self.mutate(
                            "restore inventoried owned export",
                            setting_id,
                            [
                                "rest",
                                "--method",
                                "put",
                                "--url",
                                self.rest_url(setting_id, "2021-05-01-preview"),
                                "--body",
                                "@" + str(path),
                            ],
                        )
                if self.owned_setting(source) != change["restore"]:
                    raise ValidationError("Stopped/restored export readback differs; retain destinations: " + source)
            changed = {item["source_id"] for item in plan["changes"]}
            for item in plan["snapshot"]["sources"]:
                if item["source_id"] not in changed and self.owned_setting(item["source_id"]) != item["current"]:
                    raise ValidationError("An untouched export changed during recovery; retain destinations")
            plan.update(complete=True, stopped_at=datetime.now(UTC).isoformat())
            self.save()
            self.evidence("exports-stopped", plan)
        return plan

    def rehearse_delayed_buffer(self, account: dict[str, Any], *, allow_regional: bool = False) -> dict[str, Any]:
        """Inject distinct test traffic after an apparently drained observation, using operator authority."""
        sub = account["subscription"]
        assignments = self.cache("assignments.json")
        candidates = [
            source
            for source, info in self.state["sources"].items()
            if (allow_regional or info["kind"] != "regional")
            and info["subscription"] == sub
            and assignments.get(sub, {}).get(account["region"], {}).get("resources", {}).get(source.lower())
            == account["config_id"]
        ]
        group = self.rg(sub, self.config["control_plane_group"])
        record = self.state["groups"].get(group)
        if not candidates or record is None or not self.group_owned(group, record):
            raise ValidationError("Delayed-write rehearsal lacks an owned enrolled destination")
        name = "ddlogstorage" + account["config_id"]
        expected = group + "/providers/Microsoft.Storage/storageAccounts/" + name
        if account["storage_id"].lower() != expected.lower():
            raise ValidationError("Delayed-write rehearsal destination differs from assignments")
        source = candidates[-1]
        started = datetime.now(UTC)
        marker = "lfoval-delayed-" + self.run_id + "-" + uuid.uuid4().hex
        container = "insights-logs-lfovalidation-" + uuid.uuid4().hex[:16]
        blob = "resourceId=" + source.upper() + started.strftime("/y=%Y/m=%m/d=%d/h=%H/m=00/PT1H.json")
        payload = {
            "time": started.isoformat(),
            "resourceId": source,
            "category": "LFOValidation",
            "operationName": "LFOValidationDelayedWrite",
            "properties": {"message": marker},
        }
        with (
            self.storage_auth(sub, self.config["control_plane_group"], name),
            tempfile.TemporaryDirectory(dir=self.root) as directory,
        ):
            path = Path(directory) / "delayed.json"
            path.touch(mode=0o600)
            path.write_text(json.dumps(payload, separators=(",", ":")) + "\n")
            common = ["--subscription", sub, "--account-name", name, "--auth-mode", "key"]
            self.mutate(
                "create owned delayed-write container",
                expected,
                ["storage", "container", "create", *common, "--name", container, "--public-access", "off"],
            )
            self.mutate(
                "inject owned delayed-write test record",
                expected + "/blobServices/default/containers/" + container,
                [
                    "storage",
                    "blob",
                    "upload",
                    *common,
                    "--container-name",
                    container,
                    "--name",
                    blob,
                    "--file",
                    str(path),
                    "--overwrite",
                    "false",
                ],
            )
            observed = self.az(["storage", "blob", "show", *common, "--container-name", container, "--name", blob])
            size = path.stat().st_size
            if observed["properties"]["contentLength"] != size:
                raise ValidationError("Delayed test write length differs from storage readback")
            checksum = file_digest(path)
        event_ids: list[str] = []
        required_tags = {
            "forwarder:lfo",
            "control_plane_id:" + self.state["control_plane_id"],
            "config_id:" + account["config_id"],
        }

        def delivered() -> bool:
            result = self.datadog_search(
                {
                    "filter": {
                        "from": started.isoformat(),
                        "to": "now",
                        "query": f'*:"{marker}" ' + " ".join(sorted(required_tags)),
                    },
                    "page": {"limit": 100},
                }
            )
            event_ids[:] = sorted(
                {
                    item["id"]
                    for item in result["data"]
                    if isinstance(item.get("id"), str)
                    and delivery_event_matches(item, marker, required_tags, {(container, blob)})
                }
            )
            return bool(event_ids)

        self.wait(delivered, self.config["deadlines"]["export"])
        proof = {
            "kind": "operator-injected delayed-buffer test; not native Azure diagnostic export",
            "source": source,
            "storage_id": expected,
            "container": container,
            "blob": blob,
            "bytes": size,
            "sha256": checksum,
            "marker": marker,
            "injected_at": started.isoformat(),
            "datadog_event_ids": event_ids,
            "forwarder_tags": sorted(required_tags),
            "observed_at": datetime.now(UTC).isoformat(),
        }
        self.evidence("delayed-buffer-rehearsal", proof)
        return proof

    def drain_feature_buffers(
        self, *, preserve_regional: bool = True, catalog: dict[str, Any] | None = None
    ) -> dict[str, Any]:
        self.state["evidence"].pop("drain-accepted", None)
        self.save()
        plan = self.state.get("export_stop")
        if not self.state.get("paused") or not plan or plan.get("complete") is not True:
            raise ValidationError("Drain requires completed export stopping and quiescent writers")
        allowed_holds = {"export-drain", "preserved-regional-routes"}
        if not preserve_regional and plan.get("scope") == "owned-lab":
            allowed_holds.update({"lab-shutdown", "teardown"})
            if self.config["scenario"] == "fresh":
                allowed_holds.update({"fresh-reset", "fresh-replay"})
        if set(self.state.get("cleanup_holds", {})) - allowed_holds:
            raise ValidationError("Resolve incomplete ownership/export observations before drain")
        with self.cleanup_hold("export-drain", "Delayed-write and forwarding drain is incomplete"):
            self.wait_for_quiescence()
            global_sources = {
                source.lower() for source, info in self.state["sources"].items() if info["kind"] != "regional"
            }
            required_sources = (
                global_sources
                if preserve_regional
                else {
                    item["source_id"].lower()
                    for manifest in [plan, *self.state.get("export_stop_history", [])]
                    for item in manifest["snapshot"]["sources"]
                    if item["controlled"] and item["current"] is not None
                }
            )
            latencies: dict[str, float] = {}
            for key, proof in self.state["evidence"].items():
                if key.startswith("blob-") and proof.get("source", "").lower() in required_sources:
                    latency = proof.get("observed_export_latency_seconds")
                    if type(latency) in {int, float} and 0 <= latency <= self.config["deadlines"]["export"]:
                        source = proof["source"].lower()
                        latencies[source] = max(latencies.get(source, 0), latency)
            if set(latencies) != required_sources or not required_sources:
                raise ValidationError("Every exported fixture needs measured native export latency before drain")
            window = max(120, int(max(latencies.values()) * 2) + 1)
            if window * 2 >= self.config["deadlines"]["export"]:
                raise ValidationError("Measured latency leaves insufficient time for a delayed-write drain rehearsal")
            stopped = datetime.fromisoformat(plan["stopped_at"])
            if stopped.tzinfo is None:
                raise ValidationError("Export stop cutoff lacks a timezone")
            protected_regional = {
                item["source_id"].lower(): item["current"]["storageAccountId"].lower()
                for item in plan["snapshot"]["sources"]
                if preserve_regional
                and item["controlled"]
                and item["location"].lower() != "global"
                and item["current"] is not None
                and item["current"].get("storageAccountId")
            }
            regional_cutoffs: dict[tuple[str, str, str], int] = {}

            def preserved(key: tuple[str, str, str]) -> bool:
                storage, _, blob = key
                return protected_regional.get(buffer_source_id(blob)) == storage

            quiet_since: float | None = None
            previous = None
            destinations = None
            delayed = None
            seen: dict[tuple[str, str, str], dict[str, int]] = {}
            count = 0
            final: dict[str, Any] = {}

            def drained() -> bool:
                nonlocal quiet_since, previous, destinations, delayed, count, final
                self.wait_for_quiescence()
                observation = (
                    self.observe_buffers("drain-" + str(count), catalog=catalog)
                    if catalog is not None
                    else self.observe_buffers("drain-" + str(count))
                )
                count += 1
                accounts = observation["accounts"]
                current_destinations = sorted(account["storage_id"].lower() for account in accounts)
                if destinations is not None and destinations != current_destinations:
                    raise ValidationError("Destination inventory changed during drain")
                if set(protected_regional.values()) - set(current_destinations):
                    raise ValidationError("A preserved regional destination disappeared during drain")
                destinations = current_destinations
                current = {
                    (account["storage_id"].lower(), row["container"], row["blob"]): row
                    for account in accounts
                    for row in account["blobs"]
                }
                if seen.keys() - current.keys():
                    raise ValidationError("A previously observed buffer disappeared during drain; retain destinations")
                for key, row in current.items():
                    prior = seen.get(key)
                    acknowledged = row.get("acknowledged_bytes", row["cursor"])
                    if prior and (row["bytes"] < prior["bytes"] or acknowledged < prior["cursor"]):
                        raise ValidationError("Buffer length or cursor regressed during drain; retain destinations")
                    seen[key] = {"bytes": row["bytes"], "cursor": acknowledged}
                    if preserved(key) and key not in regional_cutoffs:
                        regional_cutoffs[key] = row["bytes"] if count == 1 else 0
                signature = digest(
                    [
                        {
                            "storage_id": account["storage_id"],
                            "blobs": [
                                buffer_input(row)
                                for row in account["blobs"]
                                if not preserved((account["storage_id"].lower(), row["container"], row["blob"]))
                            ],
                        }
                        for account in accounts
                    ]
                )
                now = time.monotonic()
                if previous != signature:
                    previous, quiet_since = signature, now
                ready = True
                for account in accounts:
                    executions = account["executions"]
                    if not executions or any(item["status"] not in TERMINAL for item in executions):
                        ready = False
                        continue
                    starts = [
                        datetime.fromisoformat(item["started_at"]) if item["started_at"] else None
                        for item in executions
                    ]
                    if any(start is None or start.tzinfo is None for start in starts):
                        ready = False
                        continue
                    latest = max(executions, key=lambda item: datetime.fromisoformat(item["started_at"]))
                    began = datetime.fromisoformat(latest["started_at"])
                    if (
                        not account["stable_blobs"]
                        or not account["stable_executions"]
                        or any(
                            row.get("acknowledged_bytes", row["cursor"]) < regional_cutoffs.get(key, row["bytes"])
                            for key, row in current.items()
                            if key[0] == account["storage_id"].lower()
                        )
                        or account["deadletter_count"]
                        or latest["status"] != "Succeeded"
                        or began < stopped
                    ):
                        ready = False
                if (
                    not ready
                    or quiet_since is None
                    or now - quiet_since < window
                    or (datetime.now(UTC) - stopped).total_seconds() < window
                ):
                    return False
                if delayed is None:
                    assignments = self.cache("assignments.json")
                    eligible = [
                        account
                        for account in accounts
                        if any(
                            (not preserve_regional or info["kind"] != "regional")
                            and info["subscription"] == account["subscription"]
                            and assignments.get(info["subscription"], {})
                            .get(account["region"], {})
                            .get("resources", {})
                            .get(source.lower())
                            == account["config_id"]
                            for source, info in self.state["sources"].items()
                        )
                    ]
                    if not eligible:
                        raise ValidationError(
                            "No assigned enrolled destination is available for the delayed-write rehearsal"
                        )
                    delayed = self.rehearse_delayed_buffer(eligible[0], allow_regional=not preserve_regional)
                    quiet_since, previous = None, None
                    return False
                matching = [
                    row
                    for account in accounts
                    if account["storage_id"].lower() == delayed["storage_id"].lower()
                    for row in account["blobs"]
                    if row["container"] == delayed["container"] and row["blob"] == delayed["blob"]
                ]
                if (
                    len(matching) != 1
                    or matching[0]["bytes"] != delayed["bytes"]
                    or matching[0].get("acknowledged_bytes", matching[0]["cursor"]) != delayed["bytes"]
                ):
                    return False
                final = {
                    "observation": observation,
                    "quiet_window_seconds": window,
                    "measured_export_latencies": [
                        {"source": source, "seconds": seconds} for source, seconds in sorted(latencies.items())
                    ],
                    "exports_stopped_at": plan["stopped_at"],
                    "delayed_test": delayed,
                    "preserved_regional_routes": [
                        {"source": source, "storage_id": storage}
                        for source, storage in sorted(protected_regional.items())
                    ],
                    "regional_cutoff_bytes": [
                        {"storage_id": key[0], "container": key[1], "blob": key[2], "bytes": size}
                        for key, size in sorted(regional_cutoffs.items())
                    ],
                    "scope": "bounded observed drain and delayed-buffer rehearsal; no unbounded export-latency guarantee",
                    "destination_cleanup_scope": "globals-with-preserved-regional" if preserve_regional else "all",
                }
                return True

            deadline = time.monotonic() + self.config["deadlines"]["export"]
            self.wait(drained, self.config["deadlines"]["export"])
            while True:
                inputs_before_inventory = previous
                snapshot = self.capture_exports("post-drain")
                if any(
                    preserve_regional and item["location"].lower() == "global" and item["current"] != item["before"]
                    for item in snapshot["sources"]
                ):
                    raise ValidationError("A feature export remains after drain; retain destinations")
                if not preserve_regional and any(item["current"] is not None for item in snapshot["sources"]):
                    raise ValidationError(
                        "Full destination drain requires every inventoried owned export to be stopped"
                    )
                prior_regional = {
                    item["source_id"]: next(
                        (change["restore"] for change in plan["changes"] if change["source_id"] == item["source_id"]),
                        item["current"],
                    )
                    for item in plan["snapshot"]["sources"]
                    if item["location"].lower() != "global"
                }
                if {
                    item["source_id"]: item["current"]
                    for item in snapshot["sources"]
                    if item["location"].lower() != "global"
                } != prior_regional:
                    raise ValidationError("An untouched regional export changed during drain; retain destinations")
                if drained():
                    break
                remaining = int(deadline - time.monotonic())
                if remaining <= 0:
                    raise ValidationError("Final drain observation deadline expired; retain destinations")
                self.wait(drained, remaining)
                if previous == inputs_before_inventory:
                    break
            if protected_regional:
                self.state.setdefault("cleanup_holds", {})["preserved-regional-routes"] = {
                    "since": datetime.now(UTC).isoformat(),
                    "reason": "Regional routes remain active; global drain does not authorize deleting their destinations",
                }
            elif not preserve_regional:
                self.state.get("cleanup_holds", {}).pop("preserved-regional-routes", None)
            final["accepted_at"] = datetime.now(UTC).isoformat()
            self.evidence("drain-accepted", final)
        return final

    def shutdown_lab(self) -> dict[str, Any]:
        """Stop all owned fixture exports and drain actual destinations before reset or final disposal."""
        with self.cleanup_hold("lab-shutdown", "Full owned-lab export and buffer shutdown is incomplete"):
            self.pause()
            catalog = self.forwarder_catalog("shutdown-before")
            self.stop_exports(all_lab=True)
            drain = self.drain_feature_buffers(preserve_regional=False, catalog=catalog)
            if self.forwarder_catalog("shutdown-after") != catalog:
                raise ValidationError("Owned destinations changed during full shutdown; retain scopes")
            result = {"catalog": catalog, "drain": drain, "completed_at": datetime.now(UTC).isoformat()}
            self.evidence("lab-shutdown", result)
        return result

    def cache_blob_inventory(self) -> list[dict[str, Any]]:
        allowed = set()
        for path in (Path(__file__).resolve().parents[1] / "control_plane/cache").glob("*.py"):
            for node in ast.parse(path.read_text()).body:
                value = node.value if isinstance(node, ast.Assign | ast.AnnAssign) else None
                if isinstance(value, ast.Constant) and isinstance(value.value, str) and value.value.endswith(".json"):
                    allowed.add(value.value)
        account = self.state["cache_account"]
        with self.storage_auth(self.sub_b, self.config["control_plane_group"], account):
            rows = self.az(
                [
                    "storage",
                    "blob",
                    "list",
                    "--subscription",
                    self.sub_b,
                    "--account-name",
                    account,
                    "--auth-mode",
                    "key",
                    "--container-name",
                    "control-plane-cache",
                    "--num-results",
                    "*",
                    "--include",
                    "sv",
                ]
            )
        for row in rows:
            if (
                row["name"] not in allowed
                or row.get("snapshot")
                or row.get("versionId")
                or row["properties"].get("versionId")
            ):
                raise ValidationError("Unknown, versioned or snapshotted cache input prevents fresh reset")
        return rows

    def preserved_infrastructure(self) -> list[dict[str, Any]]:
        result = []
        required = {resource.lower() for resource in self.state["runtime_principals"]} | {
            resource.lower() for resource in self.state["tasks"].values()
        }
        required.add(
            (
                self.rg(self.sub_b, self.config["control_plane_group"])
                + "/providers/Microsoft.Storage/storageAccounts/"
                + self.state["cache_account"]
            ).lower()
        )
        seen = set()
        for sub in self.config["subscriptions"]:
            group = self.rg(sub, self.config["control_plane_group"])
            record = self.state["groups"].get(group)
            if record is None or not self.group_owned(group, record):
                raise ValidationError("Fresh reset requires confirmed current ownership of every LFO scope")
            for row in self.az(
                ["resource", "list", "--subscription", sub, "--resource-group", self.config["control_plane_group"]]
            ):
                resource_id = row["id"].lower()
                if resource_id not in required and row["type"].lower() != "microsoft.app/managedenvironments":
                    continue
                detail = self.az(["resource", "show", "--ids", row["id"]])
                seen.add(resource_id)
                result.append(
                    {
                        "id": resource_id,
                        "type": detail["type"].lower(),
                        "location": detail["location"].lower(),
                        "principal_id": (detail.get("identity") or {}).get("principalId")
                        or detail.get("properties", {}).get("principalId"),
                        "default_domain": detail.get("properties", {}).get("defaultDomain"),
                    }
                )
        if required - seen:
            raise ValidationError("A required control-plane resource disappeared before or during fresh reset")
        return sorted(result, key=lambda row: row["id"])

    def require_exports_stopped(self) -> None:
        required = {source.lower() for source in self.state["sources"]}
        required.update(
            item["source_id"].lower() for item in self.state["export_stop"]["snapshot"]["sources"] if item["controlled"]
        )
        inventory = {}
        for sub in self.config["subscriptions"]:
            inventory.update(self.source_inventory(sub))
        if any(source not in inventory or inventory[source].get("absent_parent") for source in required):
            raise ValidationError("An owned source disappeared during fresh reset; retain destinations")
        for source, row in inventory.items():
            if row.get("absent_parent"):
                continue
            if not isinstance(row["location"], str) or not row["location"]:
                raise ValidationError("An unclassified source prevents complete export-stop verification")
            if (source in required or row["location"].lower() == "global") and self.owned_setting(
                row["id"]
            ) is not None:
                raise ValidationError("An owned export is active during fresh reset; retain destinations")

    def reset_fresh_lab(self) -> dict[str, Any]:
        if self.config["scenario"] != "fresh" or not self.state.get("paused"):
            raise ValidationError("Fresh reset is forbidden outside a paused fresh-state lab")
        self.wait_for_quiescence()
        manifest = self.state.get("fresh_reset")
        if manifest is not None and manifest["phase"] != "prepared":
            return manifest
        self.state.setdefault("cleanup_holds", {})["fresh-reset"] = {
            "since": datetime.now(UTC).isoformat(),
            "reason": "Owned fresh-state cache/output reset is incomplete",
        }
        self.save()
        if manifest is None:
            shutdown = self.shutdown_lab()
            if shutdown["drain"]["destination_cleanup_scope"] != "all":
                raise ValidationError("Fresh reset requires full owned-lab drain acceptance")
            self.capture_grants("fresh-before-reset")
            archive = self.root / "fresh-cache-archive"
            archive.mkdir(mode=0o700, exist_ok=True)
            blobs = []
            account = self.state["cache_account"]
            with self.storage_auth(self.sub_b, self.config["control_plane_group"], account):
                for row in self.cache_blob_inventory():
                    path = archive / row["name"]
                    path.touch(mode=0o600)
                    self.az(
                        [
                            "storage",
                            "blob",
                            "download",
                            "--subscription",
                            self.sub_b,
                            "--account-name",
                            account,
                            "--auth-mode",
                            "key",
                            "--container-name",
                            "control-plane-cache",
                            "--name",
                            row["name"],
                            "--file",
                            str(path),
                            "--overwrite",
                            "true",
                            "--if-match",
                            row["properties"]["etag"],
                        ]
                    )
                    if path.stat().st_size != row["properties"]["contentLength"]:
                        raise ValidationError("Cache archive length differs from the inventoried blob")
                    blobs.append(
                        {
                            "name": row["name"],
                            "etag": row["properties"]["etag"],
                            "path": str(path),
                            "sha256": file_digest(path),
                        }
                    )
            outputs = self.state["evidence"]["owned-forwarder-catalog-shutdown-before"]["resources"]
            manifest = {
                "phase": "prepared",
                "full_drain_sha256": digest(shutdown["drain"]),
                "cache_blobs": blobs,
                "destinations": [resource for row in outputs for resource in (row["job_id"], row["storage_id"])],
                "preserved": self.preserved_infrastructure(),
                "deleted": [],
                "created_at": datetime.now(UTC).isoformat(),
            }
            self.state["fresh_reset"] = manifest
            self.save()
        with self.cleanup_hold("fresh-reset", "Inventoried fresh-state reset is incomplete"):
            if (
                self.state["evidence"].get("lab-shutdown", {}).get("drain", {}).get("destination_cleanup_scope")
                != "all"
            ):
                raise ValidationError("Fresh reset lacks its original full-drain evidence")
            if digest(self.state["evidence"]["lab-shutdown"]["drain"]) != manifest["full_drain_sha256"]:
                raise ValidationError("Fresh reset drain evidence changed")
            if set(self.state.get("cleanup_holds", {})) - {"fresh-reset", "fresh-replay"}:
                raise ValidationError("Unresolved ownership or drain holds prevent fresh deletion")
            if any(
                not any(
                    re.fullmatch(
                        re.escape(group.lower())
                        + r"/providers/(?:microsoft\.app/jobs/dd-log-forwarder-|microsoft\.storage/storageaccounts/ddlogstorage)[a-f0-9]{12}",
                        target.lower(),
                    )
                    for group in self.installer_group_ids()
                )
                for target in manifest["destinations"]
            ):
                raise ValidationError("Reset manifest contains a destination outside the exact owned forwarding scopes")
            self.require_exports_stopped()
            expected = {resource.lower() for resource in manifest["destinations"]}

            def actual_outputs() -> set[str]:
                return {
                    row["id"].lower()
                    for sub in self.config["subscriptions"]
                    for row in self.az(
                        [
                            "resource",
                            "list",
                            "--subscription",
                            sub,
                            "--resource-group",
                            self.config["control_plane_group"],
                        ]
                    )
                    if row["name"].lower().startswith(("ddlogstorage", "dd-log-forwarder-"))
                    and row["type"].lower() in {"microsoft.storage/storageaccounts", "microsoft.app/jobs"}
                }

            if actual_outputs() - expected:
                raise ValidationError("An unexpected forwarding output appeared during fresh reset")
            archived = {blob["name"]: blob for blob in manifest["cache_blobs"]}
            for blob in manifest["cache_blobs"]:
                if file_digest(Path(blob["path"])) != blob["sha256"]:
                    raise ValidationError("Archived cache bytes changed; reset remains incomplete")
            if any(
                row["name"] not in archived or row["properties"]["etag"] != archived[row["name"]]["etag"]
                for row in self.cache_blob_inventory()
            ):
                raise ValidationError("A cache writer changed the inventoried reset inputs")
            if self.preserved_infrastructure() != manifest["preserved"]:
                raise ValidationError("Control-plane infrastructure changed before fresh deletion")
            for target in manifest["destinations"]:
                if target in manifest["deleted"]:
                    if self.exists(target):
                        raise ValidationError(
                            "A verified-deleted forwarding name reappeared; no replacement was changed"
                        )
                    continue
                if self.exists(target):
                    sub, group, name = target.split("/")[2], target.split("/")[4], target.split("/")[-1]
                    args = (
                        [
                            "containerapp",
                            "job",
                            "delete",
                            "--subscription",
                            sub,
                            "--resource-group",
                            group,
                            "--name",
                            name,
                            "--yes",
                        ]
                        if "/microsoft.app/jobs/" in target.lower()
                        else ["storage", "account", "delete", "--subscription", sub, "--ids", target, "--yes"]
                    )
                    self.mutate("delete inventoried fresh output", target, args)
                    self.wait(lambda target=target: not self.exists(target), self.config["deadlines"]["delete"])
                manifest["deleted"].append(target)
                self.save()
            account = self.state["cache_account"]
            with self.storage_auth(self.sub_b, self.config["control_plane_group"], account):
                for blob in manifest["cache_blobs"]:
                    if file_digest(Path(blob["path"])) != blob["sha256"]:
                        raise ValidationError("Archived cache bytes changed; reset remains incomplete")
                    exists = self.az(
                        [
                            "storage",
                            "blob",
                            "exists",
                            "--subscription",
                            self.sub_b,
                            "--account-name",
                            account,
                            "--auth-mode",
                            "key",
                            "--container-name",
                            "control-plane-cache",
                            "--name",
                            blob["name"],
                        ]
                    )
                    if type(exists.get("exists")) is not bool:
                        raise ValidationError("Cache absence is unknown during fresh reset")
                    if exists["exists"]:
                        self.mutate(
                            "delete inventoried fresh cache",
                            self.rg(self.sub_b, self.config["control_plane_group"])
                            + "/providers/Microsoft.Storage/storageAccounts/"
                            + account
                            + "/blobServices/default/containers/control-plane-cache/blobs/"
                            + blob["name"],
                            [
                                "storage",
                                "blob",
                                "delete",
                                "--subscription",
                                self.sub_b,
                                "--account-name",
                                account,
                                "--auth-mode",
                                "key",
                                "--container-name",
                                "control-plane-cache",
                                "--name",
                                blob["name"],
                                "--if-match",
                                blob["etag"],
                            ],
                        )
            if (
                self.cache_blob_inventory()
                or actual_outputs()
                or any(self.exists(target) for target in manifest["destinations"])
            ):
                raise ValidationError("Fresh reset did not leave empty caches and absent forwarding outputs")
            if self.preserved_infrastructure() != manifest["preserved"]:
                raise ValidationError("Fresh reset changed preserved infrastructure")
            self.capture_grants("fresh-after-reset")
            for operation in self.state["operations"]:
                if operation["label"] in {
                    "delete inventoried fresh cache",
                    "delete inventoried fresh output",
                } and operation["status"] in {"intent", "uncertain"}:
                    operation.update(status="resolved-by-absence", finished=datetime.now(UTC).isoformat())
            manifest.update(phase="reset-complete", completed_at=datetime.now(UTC).isoformat())
            self.save()
            self.evidence("fresh-reset-complete", manifest)
        return manifest

    def verify_staged_tasks(self, phase: str) -> None:
        self.wait_for_quiescence()
        for task in TASKS:
            task_id = self.state["tasks"][task]
            if self.config["mode"] == "fa":
                self.verify_function_bytes(task_id, task, self.artifact(phase, "zips", task))
            elif (
                self.az(["resource", "show", "--ids", task_id])["properties"]["template"]["containers"][0]["image"]
                != self.config[phase]["images"][task]
            ):
                raise ValidationError("Observed task image differs from the configured artifact digest")

    def fresh_replay(self) -> None:
        if self.config["scenario"] != "fresh" or self.state["phase"] not in {
            "candidate-transition",
            "fresh-transition",
        }:
            raise ValidationError("Initial-run replay is restricted to the owned fresh-state scenario")
        self.state["phase"] = "fresh-transition"
        self.save()
        with self.cleanup_hold("fresh-replay", "Fresh-state initial-run replay is incomplete"):
            manifest = self.state.get("fresh_reset")
            if manifest is None or manifest["phase"] == "prepared":
                self.pause()
                manifest = self.reset_fresh_lab()
            if manifest["phase"] == "reset-complete":
                self.stage_tasks("candidate")
                script_id = (
                    self.rg(self.sub_b, self.config["control_plane_group"])
                    + "/providers/Microsoft.Resources/deploymentScripts/initialRun"
                )
                baseline = self.state["evidence"]["initial-script-baseline"]
                if baseline["id"].lower() != script_id.lower() or baseline["status"] != "Succeeded":
                    raise ValidationError("Completed baseline initial-run provenance is required before replay")
                if self.exists(script_id):
                    script = self.az(["resource", "show", "--ids", script_id])
                    identities = (script.get("identity") or {}).get("userAssignedIdentities", {})
                    if script["properties"]["provisioningState"] != "Succeeded" or {
                        key.lower() for key in identities
                    } != {baseline["identity"].lower()}:
                        raise ValidationError("An active or different initial-run script cannot be replaced")
                    self.mutate(
                        "remove completed owned initial script",
                        script_id,
                        [
                            "deployment-scripts",
                            "delete",
                            "--subscription",
                            self.sub_b,
                            "--resource-group",
                            self.config["control_plane_group"],
                            "--name",
                            "initialRun",
                            "--yes",
                        ],
                    )
                    self.wait(lambda: not self.exists(script_id), self.config["deadlines"]["delete"])
                module = self.installer() / "initial_run.bicep"
                deployment = (
                    self.rg(self.sub_b, self.config["control_plane_group"])
                    + "/providers/Microsoft.Resources/deployments/lfoval-fresh-"
                    + self.run_id
                )
                manifest.update(
                    phase="replay-pending",
                    replay_deployment=deployment,
                    module_sha256=file_digest(module),
                    replay_since=datetime.now(UTC).isoformat(),
                    prior_deployer_executions=[
                        item["name"] for item in self.job_executions(self.state["tasks"]["deployer_task"])
                    ],
                )
                if deployment not in self.state.setdefault("deployments", []):
                    self.state["deployments"].append(deployment)
                self.save()
            if manifest["phase"] == "replay-pending":
                deployment = manifest["replay_deployment"]
                if not any(
                    operation["label"] == "replay pinned initial run" and operation["target"] == deployment
                    for operation in self.state["operations"]
                ):
                    self.verify_staged_tasks("candidate")
                    self.require_exports_stopped()
                    cache_blobs = self.cache_blob_inventory()
                    catalog = self.forwarder_catalog("fresh-before-replay", require_assigned=False)
                    if cache_blobs or catalog:
                        raise ValidationError(
                            "Fresh replay requires actual empty caches and no baseline forwarding outputs"
                        )
                    self.evidence(
                        "fresh-empty-before-replay",
                        {
                            "cache_blobs": cache_blobs,
                            "forwarder_catalog": catalog,
                            "observed_at": datetime.now(UTC).isoformat(),
                            "full_reset_completed_at": manifest["completed_at"],
                        },
                    )
                    script_id = (
                        self.rg(self.sub_b, self.config["control_plane_group"])
                        + "/providers/Microsoft.Resources/deploymentScripts/initialRun"
                    )
                    if self.exists(script_id):
                        raise ValidationError("An initial-run script appeared after verified deletion")
                    module = self.installer() / "initial_run.bicep"
                    if file_digest(module) != manifest["module_sha256"]:
                        raise ValidationError("Pinned initial-run module changed before replay")
                    forwarder_image = self.task_setting("scaling_task", "FORWARDER_IMAGE")
                    if not forwarder_image:
                        raise ValidationError("The installed forwarder image is required for unchanged initialization")
                    url, sas = self.stage_script("candidate")
                    values = {
                        "initialRunIdentity": self.state["evidence"]["initial-script-baseline"]["identity"],
                        "controlPlaneId": self.state["control_plane_id"],
                        "storageAccountName": self.state["cache_account"],
                        "datadogApiKey": os.environ[self.config["datadog_api_key_env"]],
                        "datadogSite": self.config["datadog_site"],
                        "datadogTelemetry": True,
                        "logLevel": "INFO",
                        "monitoredSubscriptions": json.dumps(self.config["subscriptions"]),
                        "forwarderImage": forwarder_image,
                        "piiScrubberRules": self.task_setting("scaling_task", "PII_SCRUBBER_RULES") or "",
                        "resourceTagFilters": "lfo_validation_run:" + self.run_id,
                        "storageAccountUrl": url,
                        "storageAccountSas": sas,
                    }
                    self.state["evidence"].pop("drain-accepted", None)
                    self.save()
                    with self.parameters(values) as parameters:
                        self.mutate(
                            "replay pinned initial run",
                            deployment,
                            [
                                "deployment",
                                "group",
                                "create",
                                "--subscription",
                                self.sub_b,
                                "--resource-group",
                                self.config["control_plane_group"],
                                "--name",
                                deployment.rsplit("/", 1)[-1],
                                "--template-file",
                                str(module),
                                "--parameters",
                                parameters,
                                "--no-wait",
                            ],
                        )

                def completed() -> bool:
                    try:
                        return self.bootstrap_deployment_succeeded(deployment, "candidate")
                    except CLIError as exc:
                        if exc.category == "not-found":
                            return False  # A lost response never authorizes another create against partial caches.
                        raise

                self.wait(completed, self.config["deadlines"]["provision"])
                for operation in self.state["operations"]:
                    if (
                        operation["label"] == "replay pinned initial run"
                        and operation["target"] == deployment
                        and operation["status"] in {"intent", "uncertain"}
                    ):
                        operation.update(status="resolved-by-deployment", finished=datetime.now(UTC).isoformat())
                self.save()
                self.deployment_tree(deployment)
                self.capture_initial_script("candidate")
                new_deployer = []

                def deployer_terminal() -> bool:
                    self.observe_bootstrap_progress("candidate")
                    new_deployer[:] = [
                        item
                        for item in self.job_executions(self.state["tasks"]["deployer_task"])
                        if item["name"] not in manifest["prior_deployer_executions"]
                    ]
                    if len(new_deployer) > 1:
                        raise ValidationError("Fresh replay observed unexpected concurrent updater executions")
                    return len(new_deployer) == 1 and new_deployer[0]["properties"]["status"] in TERMINAL

                self.wait(deployer_terminal, self.config["deadlines"]["provision"])
                self.evidence("fresh-deployer-execution", new_deployer)
                self.pause()
                self.verify_staged_tasks("candidate")
                self.capture_bootstrap_artifacts("candidate")
                records: dict[str, list[dict[str, str]]] = {}

                def runtime_trace() -> bool:
                    for task in TASKS:
                        records[task] = self.task_telemetry(task, manifest["replay_since"])
                    shared = set.intersection(*({record["execution_id"] for record in records[task]} for task in TASKS))
                    if len(shared) > 1:
                        raise ValidationError("Initial-run telemetry has ambiguous shared execution IDs")
                    return len(shared) == 1

                self.wait(runtime_trace, self.config["deadlines"]["export"])
                resources = self.cache("resources.json")
                assignments = self.cache("assignments.json")
                if any(
                    region.lower() == "global"
                    for cache in (resources, assignments)
                    for regions in cache.values()
                    for region in regions
                ):
                    raise ValidationError("Fresh initial-run published a global region")
                if not all(
                    resources.get(info["subscription"], {})
                    .get(self.config["region"], {})
                    .get(source.lower(), {})
                    .get("include")
                    is True
                    for source, info in self.state["sources"].items()
                ):
                    raise ValidationError(
                        "Fresh initial-run did not publish every expected source before periodic execution"
                    )
                if not self.routes_ready(globals_expected=True):
                    raise ValidationError("Fresh initial-run did not create the expected assignments and owned exports")
                self.capture_grants("fresh-after-replay")
                writers = self.quiescent_snapshot()
                if writers is None:
                    raise ValidationError("A writer or updater reactivated before initial-run evidence capture")
                self.evidence(
                    "fresh-initial-run",
                    {
                        "resources": resources,
                        "assignments": assignments,
                        "runtime_records": records,
                        "module_sha256": manifest["module_sha256"],
                        "initial_script": self.state["evidence"]["initial-script-candidate"],
                        "empty_cache_observation": self.state["evidence"]["fresh-empty-before-replay"],
                        "writer_snapshot": writers,
                        "observed_before_periodic_writers": True,
                        "native_first_bootstrap_distribution_proven": False,
                        "deployer_private_artifact_error_proof_pending": not (
                            self.state["evidence"].get("bootstrap-console-candidate", {}).get("available") is True
                            and self.state["evidence"]
                            .get("bootstrap-console-candidate", {})
                            .get("artifact_permission_denial_observed")
                            is True
                        ),
                    },
                )
                manifest.update(phase="replay-complete", replay_completed_at=datetime.now(UTC).isoformat())
                self.save()
            if manifest["phase"] != "replay-complete":
                raise ValidationError("Fresh replay did not reach a verified completion boundary")
            self.state["phase"] = "candidate-transition"
            self.save()

    def require_retained_drain(self, proof: dict[str, Any]) -> None:
        """Fence the first destructive scaler against writes since the accepted drain observation."""
        if self.state["evidence"].get("drain-accepted") != proof:
            raise ValidationError("Recovery requires its current accepted drain evidence")
        old_accounts = {account["storage_id"].lower(): account for account in proof["observation"]["accounts"]}
        preserved = {
            route["source"].lower(): route["storage_id"].lower() for route in proof["preserved_regional_routes"]
        }
        cutoffs = {
            (row["storage_id"].lower(), row["container"], row["blob"]): row["bytes"]
            for row in proof["regional_cutoff_bytes"]
        }

        def ready() -> bool:
            current = self.observe_buffers("recovery-prescale")
            if {account["storage_id"].lower() for account in current["accounts"]} != old_accounts.keys():
                raise ValidationError("Destinations changed after drain; retain destinations")
            stable = True
            for account in current["accounts"]:
                storage = account["storage_id"].lower()
                before = {(row["container"], row["blob"]): row for row in old_accounts[storage]["blobs"]}
                after = {(row["container"], row["blob"]): row for row in account["blobs"]}
                if before.keys() - after.keys():
                    raise ValidationError("A previously drained input disappeared; retain destinations")
                for key, row in after.items():
                    if preserved.get(buffer_source_id(row["blob"])) == storage:
                        if row.get("acknowledged_bytes", row["cursor"]) < cutoffs.get((storage, *key), 0):
                            raise ValidationError("A preserved regional cursor fell behind its cutoff")
                        continue
                    prior = before.get(key)
                    if (
                        prior is None
                        or buffer_input(row) != buffer_input(prior)
                        or row.get("acknowledged_bytes", row["cursor"]) != row["bytes"]
                    ):
                        raise ValidationError("Global or unclassified input changed after drain; retain destinations")
                executions = account["executions"]
                if not account["stable_blobs"] or account["deadletter_count"] or not executions:
                    raise ValidationError("Forwarding changed after drain; retain destinations")
                latest = max(executions, key=lambda item: datetime.fromisoformat(item["started_at"]))
                prior_start = max(
                    datetime.fromisoformat(item["started_at"]) for item in old_accounts[storage]["executions"]
                )
                if (latest["status"] in TERMINAL and latest["status"] != "Succeeded") or (
                    datetime.fromisoformat(latest["started_at"]) < prior_start
                ):
                    raise ValidationError("Latest forwarding execution did not succeed; retain destinations")
                if not account["stable_executions"] or any(item["status"] not in TERMINAL for item in executions):
                    stable = False
            return stable

        self.wait(ready, self.config["deadlines"]["command"])

    def recover(self) -> None:
        if self.config["scenario"] != "recovery" or "recovery" not in self.config:
            raise ValidationError("Recovery requires an explicitly configured immutable recovery artifact")
        if self.state["phase"] != "delivery-observed":
            raise ValidationError("Recovery requires the complete candidate and late-source delivery rehearsal")
        self.state["phase"] = "recovery-transition"
        self.save()
        self.pause()
        self.stage_tasks("recovery")
        self.capture_grants("recovery-before")
        plan = self.stop_exports()
        drain = self.drain_feature_buffers()
        with self.cleanup_hold("recovery", "Completion-gated recovery has not finished"):
            before = self.cache("assignments.json")
            regional = {
                source.lower(): (
                    info["subscription"],
                    before.get(info["subscription"], {})
                    .get(self.config["region"], {})
                    .get("resources", {})
                    .get(source.lower()),
                )
                for source, info in self.state["sources"].items()
                if info["kind"] == "regional"
            }
            if not regional or any(config_id is None for _, config_id in regional.values()):
                raise ValidationError("Regional assignment provenance is required before recovery scaling")
            global_ids = {
                item["source_id"].lower()
                for item in plan["snapshot"]["sources"]
                if item["location"].lower() == "global"
            }

            def cache_has_no_globals(name: str) -> dict[str, Any]:
                cache = self.cache(name)
                for regions in cache.values():
                    for region, entries in regions.items():
                        if region.lower() == "global" or global_ids.intersection(
                            entries if name == "resources.json" else entries.get("resources", {})
                        ):
                            raise ValidationError("Recovery retains global IDs or a global region in " + name)
                self.evidence("recovery-" + name, cache)
                return cache

            self.run_task_once("resources_task", "recovery-discovery", phase="recovery")
            resources = cache_has_no_globals("resources.json")
            if any(
                resources.get(sub, {}).get(self.config["region"], {}).get(source, {}).get("include") is not True
                for source, (sub, _) in regional.items()
            ):
                raise ValidationError("Recovery discovery lost the included regional control")
            snapshot = self.capture_exports("recovery-prescale")
            if snapshot.get("complete") is not True or any(
                item["location"].lower() == "global" and item["current"] != item["before"]
                for item in snapshot["sources"]
            ):
                raise ValidationError("Recovery export inventory is incomplete or has dangling feature exports")
            if set(self.state.get("cleanup_holds", {})) - {"recovery", "preserved-regional-routes"}:
                raise ValidationError("Unresolved export or drain hold prevents recovery scaling")
            if any(
                not self.http(info["host"], "/health")
                for info in self.state["sources"].values()
                if info["kind"] == "regional"
            ):
                raise ValidationError("Regional control is unhealthy before recovery scaling")
            self.require_retained_drain(drain)
            self.run_task_once("scaling_task", "recovery-scaling-first", phase="recovery")
            self.run_task_once("scaling_task", "recovery-scaling-second", phase="recovery")
            assignments = cache_has_no_globals("assignments.json")
            if any(
                assignments.get(sub, {}).get(self.config["region"], {}).get("resources", {}).get(source) != config_id
                for source, (sub, config_id) in regional.items()
            ):
                raise ValidationError("Recovery changed an existing regional assignment")
            # Diagnostics defaults a missing resource-cache entry to included. Both cache barriers
            # must pass before its first post-recovery execution.
            self.run_task_once("diagnostic_settings_task", "recovery-diagnostics", phase="recovery")
            self.delivery("recovery", globals_expected=False)
            self.capture_grants("recovery-after")
            self.evidence(
                "recovery-observed",
                {
                    "completed_at": datetime.now(UTC).isoformat(),
                    "discovery_then_scaling_then_diagnostics": True,
                    "regional_assignments_preserved": True,
                    "schedules_resumed": False,
                    "qa_artifact_identity_still_required": True,
                },
            )
            self.state["phase"] = "recovery-observed"
            self.save()

    def audit_residuals(self) -> list[dict[str, str]]:
        if not self.state.get("root_deployment"):
            return []  # No LFO installer/runtime ever had authority to create these effects.
        control_plane_id = self.state.get("control_plane_id")
        if not control_plane_id:
            return [
                {
                    "id": self.state["root_deployment"],
                    "status": "unknown",
                    "reason": "Missing installed ownership identifier; cannot complete independent RBAC/setting scan",
                }
            ]
        residuals = []
        scanned = 0
        absent_parents = {}
        baseline = self.state["evidence"]["preflight"]["inventories"]
        for sub in self.config["subscriptions"]:
            prior = {entry["id"].lower() for key in ("grants", "roles") for entry in baseline[sub][key]}
            assignments = self.az(
                [
                    "role",
                    "assignment",
                    "list",
                    "--all",
                    "--include-inherited",
                    "--fill-principal-name",
                    "false",
                    "--fill-role-definition-name",
                    "false",
                    "--subscription",
                    sub,
                ]
            )
            definitions = self.az(["role", "definition", "list", "--subscription", sub])
            for assignment in assignments:
                if (
                    assignment["id"].lower() not in prior
                    and assignment.get("description") == "ddlfo" + control_plane_id
                ):
                    residuals.append(
                        {
                            "id": assignment["id"],
                            "status": "retained",
                            "reason": "Independent inventory found an owned assignment",
                        }
                    )
            for definition in definitions:
                if (
                    definition["id"].lower() not in prior
                    and definition.get("roleName") == "ContainerAppStartRole" + control_plane_id
                ):
                    residuals.append(
                        {
                            "id": definition["id"],
                            "status": "retained",
                            "reason": "Independent inventory found an owned role",
                        }
                    )
            for source_record in self.source_inventory(sub).values():
                if source_record.get("absent_parent"):
                    absent_parents[source_record["parent_id"].lower()] = source_record["absent_parent"]
                    continue
                source = source_record["id"]
                try:
                    settings = self.az(
                        [
                            "monitor",
                            "diagnostic-settings",
                            "list",
                            "--subscription",
                            sub,
                            "--resource",
                            source,
                        ]
                    )
                except CLIError as exc:
                    if exc.category == "not-found":
                        continue
                    raise
                settings = settings.get("value", []) if isinstance(settings, dict) else settings
                scanned += 1
                for setting in settings:
                    if setting["name"].lower() == self.state["setting_name"]:
                        residuals.append(
                            {
                                "id": source,
                                "status": "retained",
                                "reason": "Independent scan found an exact-name owned diagnostic setting",
                            }
                        )
        self.evidence(
            "independent-residual-scan",
            {
                "subscriptions": self.config["subscriptions"],
                "sources_scanned": scanned,
                "absent_parents": list(absent_parents.values()),
                "complete": True,
                "owned_residual_count": len(residuals),
            },
        )
        return residuals

    def failed_lab_failure(self) -> dict[str, Any] | None:
        evidence = self.state["evidence"]
        failure = evidence.get("run-failure")
        if failure is not None:
            if not isinstance(failure, dict) or not failure:
                raise ValidationError("Invalid recorded run failure")
            return failure
        observations = evidence.get("scenario-observations", {})
        bound = (
            isinstance(observations, dict)
            and observations.get("complete") is True
            and observations.get("run_id") == self.run_id
            and observations.get("config_digest") == self.state["config_digest"]
            and observations.get("collector_sha256") in {item["harness_sha256"] for item in self.state["invocations"]}
        )
        cleanup = evidence.get("cleanup-failure")
        if cleanup is not None:
            if (
                not isinstance(cleanup, dict)
                or not bound
                or cleanup.get("phase") != "cleanup-failed"
                or cleanup.get("run_id") != self.run_id
                or cleanup.get("config_digest") != self.state["config_digest"]
                or cleanup.get("scenario_observations_sha256") != digest(observations)
            ):
                raise ValidationError("Recorded cleanup failure differs from its run or functional observations")
            return cleanup
        if bound and self.state["phase"] == "cleanup-failed" and self.state.get("cleanup_holds"):
            self.evidence(
                "cleanup-failure",
                {
                    "phase": "cleanup-failed",
                    "type": "CleanupFailure",
                    "run_id": self.run_id,
                    "config_digest": self.state["config_digest"],
                    "scenario_observations_sha256": digest(observations),
                    "holds": self.state["cleanup_holds"],
                    "recorded_at": datetime.now(UTC).isoformat(),
                    "scope": "Recorded cleanup holds after completed functional observations; no full-run acceptance",
                },
            )
            return evidence["cleanup-failure"]
        return None

    def prepare_failed_lab_disposal(self) -> None:
        failure = self.failed_lab_failure()
        if failure is None:
            raise ValidationError("Discarding disposable lab data requires a recorded failed run")
        receipt = self.state["evidence"].get("failed-lab-disposal")
        if receipt is not None:
            expected = {
                "run_id": self.run_id,
                "config_digest": self.state["config_digest"],
                "original_failure_sha256": digest(failure),
                "export_stop_sha256": digest(self.state.get("export_stop")),
                "discard_generated_lab_data": True,
                "drain_proven": False,
                "functional_acceptance_credit": False,
            }
            if not isinstance(receipt, dict) or any(receipt.get(key) != value for key, value in expected.items()):
                raise ValidationError("Failed-lab disposal receipt differs from this run or its export-stop proof")
            scan = receipt.get("independent_scan")
            if not isinstance(scan, dict) or scan.get("complete") is not True:
                raise ValidationError("Failed-lab disposal lacks a complete independent inventory")
            return
        self.wait_for_quiescence()
        targets = {target.lower() for target in self.state.get("deployment_targets", [])}
        for target in self.group_ids():
            record = self.state["groups"].get(target)
            created = (
                record is not None
                and record["absent_before"]
                and (record["confirmed"] or (record.get("installer") and target.lower() in targets))
            )
            if not created or not self.group_owned(target, record):
                raise ValidationError("Failed-lab disposal requires every current group to retain create provenance")
        self.stop_exports(all_lab=True)
        self.require_exports_stopped()
        for residual in self.audit_residuals():
            if (
                re.search(
                    r"/providers/microsoft\.authorization/(?:roleassignments|roledefinitions)/[^/]+$",
                    residual["id"],
                    re.I,
                )
                is None
            ):
                raise ValidationError("An owned setting or unknown effect remains before failed-lab disposal")
        scan = self.state["evidence"].get("independent-residual-scan")
        if not isinstance(scan, dict) or scan.get("complete") is not True:
            raise ValidationError("Failed-lab disposal lacks a complete independent inventory")
        self.evidence(
            "failed-lab-disposal",
            {
                "run_id": self.run_id,
                "config_digest": self.state["config_digest"],
                "original_failure_sha256": digest(failure),
                "export_stop_sha256": digest(self.state["export_stop"]),
                "independent_scan": scan,
                "discard_generated_lab_data": True,
                "drain_proven": False,
                "functional_acceptance_credit": False,
                "prepared_at": datetime.now(UTC).isoformat(),
                "scope": "Explicit disposal of failed, absent-before owned lab scopes; generated fixture data is disposable under plan 03. No successful verification or customer recovery claim.",
            },
        )

    def down(self, *, discard_failed_lab_data: bool = False) -> None:
        self.context()
        if discard_failed_lab_data and self.failed_lab_failure() is None:
            raise ValidationError("Discarding disposable lab data requires a recorded failed run")
        if self.state["phase"] == "disposed":
            residuals = []
            for target in self.group_ids():
                try:
                    if self.exists(target):
                        residuals.append(
                            {
                                "id": target,
                                "status": "foreign-or-replacement",
                                "reason": "Name was reused after verified disposal; no mutation attempted",
                            }
                        )
                except ValidationError:
                    residuals.append(
                        {
                            "id": target,
                            "status": "unknown",
                            "reason": "Disposed target could not be read",
                        }
                    )
            atomic_json(self.root / "residuals.json", residuals)
            if residuals:
                raise ValidationError(
                    "Disposed lab names are present or unknown; replacement resources were not changed"
                )
            return
        # Clean up any secret parameter files left by SIGKILL before reading more state.
        for pattern in (".parameters-*", ".job-patch.json"):
            for path in self.root.glob(pattern):
                path.unlink(missing_ok=True)
        residuals: list[dict[str, str]] = []
        try:
            self.cancel_deployments()
        except ValidationError as exc:
            residuals.append(
                {
                    "id": self.state.get("root_deployment", ""),
                    "status": "unknown",
                    "reason": str(exc),
                }
            )
        if self.state.get("root_deployment") and "tasks" not in self.state:
            with contextlib.suppress(ValidationError, CLIError):
                self.discover_tasks()
        with contextlib.suppress(ValidationError):
            self.pause()
        shutdown_holds = {"preserved-regional-routes", "lab-shutdown", "export-drain", "teardown"}
        if (
            (discard_failed_lab_data or "failed-lab-disposal" in self.state["evidence"])
            and self.config["scenario"] == "fresh"
            and self.state["evidence"].get("run-failure", {}).get("phase") == "fresh-transition"
        ):
            shutdown_holds.update({"fresh-reset", "fresh-replay"})
        if (
            (discard_failed_lab_data or "failed-lab-disposal" in self.state["evidence"])
            and self.config["scenario"] == "recovery"
            and self.state["evidence"].get("run-failure", {}).get("phase") == "recovery-transition"
        ):
            shutdown_holds.add("recovery")
        if (self.state.get("root_deployment") or self.state.get("tasks")) and not set(
            self.state.get("cleanup_holds", {})
        ) - shutdown_holds:
            try:
                with self.cleanup_hold("teardown", "Installed runtime disposal preparation is incomplete"):
                    if discard_failed_lab_data or "failed-lab-disposal" in self.state["evidence"]:
                        self.prepare_failed_lab_disposal()
                        for key in shutdown_holds - {"teardown"}:
                            self.state["cleanup_holds"].pop(key, None)
                        self.save()
                    else:
                        receipt = self.state["evidence"].get("teardown-shutdown")
                        shutdown = (
                            self.shutdown_lab() if receipt is None else self.state["evidence"].get("lab-shutdown")
                        )
                        if (
                            not isinstance(shutdown, dict)
                            or shutdown.get("drain", {}).get("destination_cleanup_scope") != "all"
                        ):
                            raise ValidationError("Teardown lacks its full owned-lab shutdown proof")
                        expected = {
                            "run_id": self.run_id,
                            "config_digest": self.state["config_digest"],
                            "shutdown_sha256": digest(shutdown),
                        }
                        if receipt is None:
                            self.require_retained_drain(shutdown["drain"])
                            self.require_exports_stopped()
                            self.evidence("teardown-shutdown", expected)
                        elif receipt != expected:
                            raise ValidationError("Teardown shutdown receipt differs from this run or its proof")
            except (ValidationError, KeyError) as exc:
                residuals.append(
                    {
                        "id": self.rg(self.sub_b, self.config["control_plane_group"]),
                        "status": "retained",
                        "reason": str(exc)
                        if isinstance(exc, ValidationError)
                        else "Partial runtime or shutdown evidence could not be verified",
                    }
                )
        if self.state.get("cleanup_holds"):
            for target in self.group_ids():
                residuals.append(
                    {
                        "id": target,
                        "status": "retained",
                        "reason": "Unresolved cleanup hold; preserve sources, destinations and forwarders",
                    }
                )
            atomic_json(self.root / "residuals.json", residuals)
            self.state["phase"] = "cleanup-failed"
            self.save()
            raise ValidationError(
                "Cleanup retained destinations; reconcile the durable hold before deleting scopes or grants"
            )
        try:
            self.delete_grants()
        except (ValidationError, KeyError) as exc:
            residuals.append(
                {
                    "id": self.rg(self.sub_b, self.config["control_plane_group"]),
                    "status": "retained",
                    "reason": str(exc),
                }
            )
        targets = {v.lower() for v in self.state.get("deployment_targets", [])}
        for target in self.group_ids():
            record = self.state["groups"].get(target)
            try:
                if not self.exists(target):
                    if (
                        record is not None
                        and not record["confirmed"]
                        and any(
                            operation["target"] == target
                            and operation["label"] == "create fixture group"
                            and operation["status"] in {"intent", "uncertain"}
                            for operation in self.state["operations"]
                        )
                    ):
                        residuals.append(
                            {
                                "id": target,
                                "status": "pending",
                                "reason": "Uncertain create has no terminal no-effect proof",
                            }
                        )
                    continue
                confirmed = (
                    record is not None
                    and record["absent_before"]
                    and (
                        record["confirmed"]
                        or (record.get("installer") and target.lower() in targets)
                        or self.reconcile_group_create(target, record)
                    )
                )
                if confirmed and not self.group_owned(target, record):
                    confirmed = False
                if not confirmed:
                    residuals.append(
                        {
                            "id": target,
                            "status": "unknown",
                            "reason": "No confirmed create provenance",
                        }
                    )
                    continue
                if residuals:
                    residuals.append(
                        {
                            "id": target,
                            "status": "retained",
                            "reason": "Resolve earlier cleanup failures before deleting scopes",
                        }
                    )
                    continue
                self.mutate(
                    "delete owned group",
                    target,
                    [
                        "group",
                        "delete",
                        "--subscription",
                        target.split("/")[2],
                        "--name",
                        target.split("/")[-1],
                        "--yes",
                        "--no-wait",
                    ],
                )
                self.wait(
                    lambda target=target: not self.exists(target),
                    self.config["deadlines"]["delete"],
                )
            except ValidationError as exc:
                residuals.append({"id": target, "status": "unknown", "reason": str(exc)})
        # Independently verify effects beyond the deployment-operation target list.
        if not residuals:
            try:
                residuals.extend(self.audit_residuals())
            except (
                ValidationError,
                KeyError,
                TypeError,
                SyntaxError,
                ValueError,
                OSError,
            ):
                residuals.append(
                    {
                        "id": self.state.get("root_deployment", ""),
                        "status": "unknown",
                        "reason": "Independent source/RBAC inventory could not complete",
                    }
                )
        # Delete metadata only after effects have been reconciled and disposed.
        if not residuals:
            for deployment in reversed(self.state.get("deployments", [])):
                try:
                    url = self.rest_url(deployment, "2022-09-01")
                    self.mutate(
                        "delete owned deployment record",
                        deployment,
                        ["rest", "--method", "delete", "--url", url],
                    )
                    self.wait(
                        lambda url=url: self.rest_absent(url),
                        self.config["deadlines"]["delete"],
                    )
                except CLIError as exc:
                    if exc.category != "not-found":
                        residuals.append({"id": deployment, "status": "unknown", "reason": str(exc)})
                except ValidationError as exc:
                    residuals.append({"id": deployment, "status": "unknown", "reason": str(exc)})
        for target in [
            *self.group_ids(),
            *([self.state["staging_account"]] if "staging_account" in self.state else []),
        ]:
            try:
                if self.exists(target):
                    residuals.append(
                        {
                            "id": target,
                            "status": "retained",
                            "reason": "Present on final read",
                        }
                    )
            except ValidationError as exc:
                residuals.append({"id": target, "status": "unknown", "reason": str(exc)})
        if not residuals:
            for operation in self.state["operations"]:
                if operation["status"] in {"intent", "uncertain"}:
                    disposed_scope = any(
                        record.get("confirmed")
                        and (
                            operation["target"].lower() == group.lower()
                            or operation["target"].lower().startswith(group.lower() + "/")
                        )
                        for group, record in self.state["groups"].items()
                    )
                    deployment_terminal = self.state.get("deployment_reconciled") and operation[
                        "target"
                    ] in self.state.get("deployments", [])
                    if disposed_scope or deployment_terminal:
                        operation["status"] = "resolved-by-disposal"
                    else:
                        residuals.append(
                            {
                                "id": operation["target"],
                                "status": "pending",
                                "reason": "Mutation lacks terminal reconciliation evidence",
                            }
                        )
        atomic_json(self.root / "residuals.json", residuals)
        self.state["phase"] = "cleanup-failed" if residuals else "disposed"
        self.save()
        if residuals:
            raise ValidationError("Cleanup has retained or unknown resources; inspect residuals.json and retry down")

    def rest_absent(self, url: str) -> bool:
        try:
            self.az(["rest", "--method", "get", "--url", url])
        except CLIError as exc:
            if exc.category == "not-found":
                return True
            raise
        return False


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("preflight", "up", "verify", "qa", "down", "run"))
    parser.add_argument("--config", type=Path)
    parser.add_argument("--run-dir", type=Path, required=True)
    parser.add_argument(
        "--discard-failed-lab-data",
        action="store_true",
        help="down only: dispose failed owned lab data without claiming a successful drain",
    )
    args = parser.parse_args(argv)
    if args.discard_failed_lab_data and args.command != "down":
        parser.error("--discard-failed-lab-data is only valid with down")
    if args.command in {"preflight", "up", "run"} and args.config is None:
        parser.error("this command requires --config")
    config = json.loads(args.config.read_text()) if args.config else None

    def interrupted(signum: int, frame: Any) -> None:
        raise ValidationError(f"Interrupted by signal {signum}; run down with the same run directory")

    previous = {sig: signal.signal(sig, interrupted) for sig in (signal.SIGINT, signal.SIGTERM)}
    try:
        with locked_run(args.run_dir):
            lab = Lab(args.run_dir, config)
            if args.command == "run":
                if lab.state["phase"] not in {"new", "preflight"}:
                    raise ValidationError("Run requires a new lab; use verify or explicit down for an existing lab")
                try:
                    lab.up()
                    lab.verify()
                except BaseException as exc:
                    lab.evidence(
                        "run-failure",
                        {
                            "phase": lab.state["phase"],
                            "type": type(exc).__name__,
                            "reason": str(exc) if isinstance(exc, ValidationError) else "Raw exception text withheld",
                            "time": datetime.now(UTC).isoformat(),
                            **(
                                {"azure_resource_read": exc.context}
                                if isinstance(exc, CLIError) and exc.context
                                else {}
                            ),
                        },
                    )
                    raise
                finally:
                    for sig in previous:
                        signal.signal(sig, signal.SIG_IGN)
                    lab.down()
            else:
                if args.command == "down":
                    for sig in previous:
                        signal.signal(sig, signal.SIG_IGN)
                if args.discard_failed_lab_data:
                    lab.down(discard_failed_lab_data=True)
                else:
                    getattr(lab, args.command)()
    except (
        ValidationError,
        OSError,
        ValueError,
        KeyError,
        subprocess.CalledProcessError,
    ) as exc:
        # Arbitrary subprocess/credential-bearing error text is never emitted.
        print(
            str(exc)
            if isinstance(exc, ValidationError)
            else f"Validation failed ({type(exc).__name__}); inspect the private run journal",
            file=sys.stderr,
        )
        return 1
    finally:
        for sig, handler in previous.items():
            signal.signal(sig, handler)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
