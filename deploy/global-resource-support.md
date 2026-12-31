# Validate global resource support in a CAJ lab

Controlled CAJ fresh replay, preserved-state upgrade, and recovery passed in one subscription. The build manifest records their source revisions and evidence hashes. Wider promotion remains blocked.

Use this guide for Container Apps Jobs control planes. Function Apps control-plane hosting is outside this validation scope. Function Apps remain supported log sources. This task does not authorize fleet migration or shared artifact promotion.

## Prepare an isolated lab

1. Copy [sandbox.example.json](../scripts/global_resource_fixtures/sandbox.example.json) outside the checkout. Replace every example value. Use a separate configuration and private run directory for each `fresh`, `upgrade`, and `recovery` case.
2. Record the cloud, tenant, management group, operator, source subscriptions, physical region, unused group names, deadlines, and immutable artifact hashes. Keep credentials in the environment variables named by the configuration. Set run directories to mode `0700`.
3. Use the unmodified CAJ installer at integrations-management revision `490c63e95cc46db09a5d27eff22bc546dc0af20b`. Freeze baseline artifacts separately. An installer revision or mutable bootstrap tag does not pin runtime bytes.
4. Verify that the configured physical region matches the deployed control-plane storage location. Install the lowercase-canonicalized scaler and forwarder before discovery can admit globals.

Discovery retains each supported global source's ARM ID and source subscription, and places its cache entry under the physical control-plane region before publication. Derive the source's global location from ARM source or parent metadata; the destination bucket does not preserve that location. Reject an empty or `global` target before replacing existing caches. Preserve existing filters, regional assignments, schemas, dependencies, and runtime permissions.

The installer creates a forwarding group with the control-plane group name in each monitored subscription. The CLI rejects pre-existing groups. Use existing operator access. Do not adopt shared resources, add runtime grants, register providers, or change authentication to pass validation. The optional `bootstrap_registry` selects the pinned installer's existing registry parameter without pinning mutable tags.

Use the corrected standalone Go forwarder recorded in [global-resource-support-builds.json](global-resource-support-builds.json). It accepts a blob when creation or last modification falls within the existing two-hour lookback. Keep that image fixed across the pre-feature baseline, candidate, and recovery control-plane comparisons. This matrix does not exercise an upgrade from the old Go binary. An old blob modified after its cursor expired can replay from the beginning. Do not claim exactly-once delivery or restored historical cursors.

Freeze source and configuration, then run the checks and preflight:

```sh
python3 -m unittest discover -s scripts/tests -p 'test_validate_global_resources.py'
python3 -m ruff check --config control_plane/pyproject.toml scripts/validate_global_resources.py scripts/tests/test_validate_global_resources.py
python3 -m ruff format --check --config control_plane/pyproject.toml scripts/validate_global_resources.py scripts/tests/test_validate_global_resources.py
python3 -m pyright --project control_plane/pyproject.toml scripts/validate_global_resources.py scripts/tests/test_validate_global_resources.py
node --check scripts/global_resource_fixtures/server.js
python3 scripts/validate_global_resources.py preflight --config "$LFO_VALIDATION_CONFIG" --run-dir "$LFO_VALIDATION_RUN_DIR"
```

Preserve the journal and private evidence across retries. Resumed phases recheck cloud, tenant, subscriptions, and operator. An incomplete read cannot prove absence. A submitted create with an uncertain outcome remains a residual.

## Complete each acceptance case

```sh
python3 scripts/validate_global_resources.py run --config "$LFO_VALIDATION_CONFIG" --run-dir "$LFO_VALIDATION_RUN_DIR"
```

`run` installs, verifies, and performs normal shutdown. Record its actual OS exit and timeout result. Resume a recorded verification phase with `verify --run-dir "$LFO_VALIDATION_RUN_DIR"`. Reusing `run` does not dispose of an installed baseline.

Require baseline regional delivery and global rejection, then candidate delivery through the assigned destinations. The fixtures include a Web App, Azure Front Door Standard, and Traffic Manager. Each delivery receipt needs the exact owned setting and destination, enabled dynamic log categories, native export, and distinct Datadog events from that route. Traffic Manager requires measured Down and Up events. Use the request time as the cutoff. A valid event can precede its status poll.

A complete case also requires all of the following:

- Successful native, helper, qualification, and case-workflow OS exits without a timeout. Installation or a delivery component alone cannot pass a case.
- Phase-matched task, initializer, updater, and forwarder artifacts and identities. Baseline and acceptance runtime grants must match, including inherited assignments, definitions, and scopes.
- Empty owned state before fresh replay, or preserved assignments, cursors, and destinations during upgrade. Observe initialization and placement before periodic writers resume.
- Actual scheduled execution records and telemetry for late-source enrollment, followed by provider and tag exclusion and re-inclusion. Later controlled runs cannot replace periodic evidence.
- Ordered recovery checks, final normal all-destination drain, independent residual scans, repeated cleanup, and unchanged unrelated sentinels.

Bind receipts to the run, configuration digest, collector source, observation hashes, and phase window. Reject stale events or mismatched artifacts. Freeze `scenario-observations` before teardown.

The approved lab uses one source subscription. Live mixed-case evidence covers filter removal and re-inclusion, regional-route preservation, and shared-environment survival. The local regression covers empty-region deletion. Withhold live cross-subscription and `delete_region` execution claims, and nested SKU claims beyond actual observations.

Preserve unrelated settings. Slot reservation needs separate fixture-only authority. It may remove one identified auto-added setting only on a new, owned app when all five slots are full and this deployment's setting is absent. Require preservation readback, a journal, a four-hour limit, and at most 60 removals per run. Never restart an expired or stopped helper or apply the exception to another source.

## Pause writers before changing artifacts

Inventory exact owned IDs and principals. Keep forwarders active while periodic writers, deployer, and updater are paused. Save each job's scheduling configuration without secrets. Set the owned CAJ job to Manual with this body:

```json
{"properties":{"configuration":{"triggerType":"Manual","manualTriggerConfig":{"parallelism":1,"replicaCompletionCount":1}}}}
```

```sh
az rest --method patch --url "${ARM_ENDPOINT}${JOB_ID}?api-version=2026-01-01" --body @manual-trigger.json
az containerapp job stop --ids "$JOB_ID"
az containerapp job execution list --subscription "$CP_SUBSCRIPTION_ID" --resource-group "$CP_RESOURCE_GROUP" --name "$JOB_NAME"
```

At the periodic-evidence boundary, omit the stop command and let active executions finish within the existing deadline. Failed or stopped executions in that schedule window fail acceptance. Require Manual readback and two stable writer observations before staging. Stage only quiescent Manual jobs, then verify image, container, default entrypoint, version, and installed identity on their successful execution templates.

Keep the deployer Manual throughout validation. Its artifact-read denial requires matching execution, image, store, principal, manifest-read frame, and `AuthorizationPermissionMismatch` evidence in one bound capture. Missing logs or an operator-side 403 do not establish that cause. Do not grant artifact access to bypass the check.

After verification, restore only the three periodic schedules:

```sh
az rest --method patch --url "${ARM_ENDPOINT}${JOB_ID}?api-version=2026-01-01" --body @saved-trigger.json
```

Resume an updater only when its selected artifacts retain safe consumers. Wider promotion requires consumer-first installation or authoritative proof that all targeted configurations are already lowercase.

## Drain before reset or recovery

After writer quiescence, inventory supported global parents and existing nested resources, including filtered and late sources. Save complete prior setting payloads. Match current settings to assignments and destinations. Missing enrolled sources, incomplete enumeration, uncertain ownership, or changed payloads block destructive transitions.

Stop only feature-added settings with the exact name `(datadog_log_forwarding_ + CONTROL_PLANE_ID).lower()` and recorded destination. Restore modified pre-existing settings to their saved complete payloads. Preserve regional, customer, and other deployments' settings. Incomplete readback retains destinations.

Require visible bytes acknowledged, zero dead letters, and successful forwarding after exports stop. Retained acknowledgements apply only to unchanged input identity and metadata. Unrelated appends preserve that input's proof. Changed or unproved inputs remain pending. Never clear or restore cursors to pass a drain.

The CLI enforces measured-delay quiet windows, an operator-injected delayed-buffer rehearsal with its own-route event, and final inventory and buffer checks. Full shutdown covers all paired owned forwarding jobs and storage accounts, including unassigned pairs. Global-only recovery can use regional cutoffs while a separate hold retains regional destinations. Finite observations do not prove a future export-delay bound.

Microsoft's [Event Hubs troubleshooting guide](https://learn.microsoft.com/en-us/troubleshoot/azure/azure-monitor/diagnostic-settings/data-flow/deleted-event-hub-automatically-recreated) describes diagnostic-setting configuration that can stay cached for approximately one hour after deletion and continue sending data. The normal drain checks remain the cleanup gate.

Only a drained `fresh` case can archive and conditionally remove owned caches and forwarding outputs. Verify empty state and preserved control-plane resources, identities, grants, and environments before replay. The pinned initializer uses the installed identity. Record the executed digest-emitting wrapper's hash separately from the published unmodified `initial_run.sh` input. Do not claim native first-bootstrap candidate distribution or direct execution of the complete unmodified published script.

## Rehearse recovery

Prefer a forward fix when ownership or drain completeness is uncertain. Keep updater and periodic writers paused and forwarders active:

1. Reconcile the post-quiescence inventory, including late and filtered sources. Stop feature-added global settings or restore modified settings to their full prior payloads.
2. Complete global export drain and delayed-buffer checks before pruning caches.
3. Run discovery from the digest-matched recovery candidate. Verify global resource removal, an included healthy regional route, and retained lowercase consumer fixes.
4. Repeat inventory and drain checks before scaling. Complete scaling twice. Require global assignment pruning and unchanged regional assignments before diagnostics.
5. Run diagnostics, then prove regional delivery and absence of dangling global settings again. Retain regional destinations until full shutdown.

For a manifest-approved source, inspect its exact owned setting before selecting deletion or restoration:

```sh
az monitor diagnostic-settings show --subscription "$SOURCE_SUBSCRIPTION_ID" --resource "$SOURCE_ID" --name "$OWNED_SETTING_NAME"
az monitor diagnostic-settings delete --subscription "$SOURCE_SUBSCRIPTION_ID" --resource "$SOURCE_ID" --name "$OWNED_SETTING_NAME"
az rest --method put --url "${ARM_ENDPOINT}${SOURCE_ID}/providers/Microsoft.Insights/diagnosticSettings/${OWNED_SETTING_NAME}?api-version=2021-05-01-preview" --body @prior-setting-put-payload.json
```

The restoration payload contains every saved setting property. Preserve ownership and destination checks for either operation. Do not use generic uninstall or `control_plane/scripts/remove_diagnostic_settings.py` for recovery. The latter deletes generic-prefix settings across a subscription.

Build recovery in an isolated copy of the feature source. Apply [global-resource-support-recovery.patch](global-resource-support-recovery.patch), retaining both lowercase consumer fixes. Use the existing task build scripts and Dockerfiles, a distinct version, and `linux/amd64` images. Verify actual recovery artifacts' global rejection and mixed-case behavior. Attribute the 408 normal-feature tests to feature source. Report recovery's separate rejection and cleanup checks. Its original selected suite recorded 114 passed, with four initializer tests deselected.

## Verify artifacts and release scope

Use [global-resource-support-builds.json](global-resource-support-builds.json) for sealed source, patch, ZIP, blob, and image identities:

```sh
python3 scripts/validate_global_resources.py qa --config "$LFO_VALIDATION_CONFIG" --run-dir "$LFO_QA_VERIFICATION_RUN_DIR"
```

Require ETag-bound blob downloads to match sealed SHA-256 values. Match each configured OCI index and selected AMD64 descriptor to its own sealed reference. Missing, changed, unreadable, or differently scoped artifacts fail. `qa` reads existing QA resources and writes private evidence. It does not publish or change shared tags, registry policy, or grants.

The eight control-plane blobs and six candidate and recovery images have publication equality evidence. Their source remains `f090893c7f50a82d7d53c0e5b7ca376094e95052`. The corrected standalone forwarder uses that public source plus the exact Go patch recorded in the build manifest. All 30 production Go and module files match revision `11689e19a75841e48a9a5b01f9ab5d48d1def859`. Its isolated bootstrap namespace also contains four exact copies of the existing baseline control-plane images. Keep the recorded build version and patch provenance.

Publication equality does not establish installed identity or functional acceptance. Keep published initializer input and executed wrapper hashes separate. Mutable bootstrap references do not prove physical runtime pull digests.

Mark QA complete only for actual passing CAJ fresh replay, upgrade, and recovery with explicit one-subscription scope. Keep wider updater promotion blocked. Existing manual `publish-tasks` and `publish-task-images` jobs remain outside this task's authority.

After upgrade, supported global sources that pass the existing filters become eligible automatically; there is no feature flag. Record the newly enabled categories and measured log volume, destination storage usage, forwarder runtime, and available cost observations before wider rollout. The generated lab's probe traffic does not predict production volume or cost. Keep production cost assessment and the owner-approved recovery strategy as wider-promotion gates.

Global and regional sources share the existing forwarding pool within each source subscription and physical region. The current scaler declines a scale-up pass when its regional forwarder count is already 15 or more (`MAX_FORWARDERS_PER_REGION`). A permitted pass can create multiple forwarders, so this guard is not a hard quota or cost cap. Services without exportable log categories remain skipped by diagnostics, but existing scaling behavior can still provision their destination region.

Preserve earlier failed and interrupted outcomes. Cases 25, 26, 29, 30, 31, and 32 failed. Cases 27 and 28 were interrupted. Generated-lab disposal passed for cases 25 through 32. Case 24's original full-command numeric exit remains unknown.

Case 30 failed on a scheduled scaling execution with exit code 1. Its application cause remains unproved, although normal drain, shutdown, disposal, repeated cleanup, and unrelated sentinels passed. Case 31 failed normal drain after partial cursors disappeared for two old buffers with recent writes. Its cleanup explicitly discarded generated lab data, so normal drain remains unproved for that run. The approved Go correction and full CAJ rerun address that observed failure. Cleanup never passes a failed acceptance case or establishes an unbounded export-delay guarantee.

Case 32 passed its baseline delivery component, then failed while listing slots on an unrelated App Service resource. Azure returned `BadRequest` with extended code `59970`: “This is currently not supported.” Later reads found the parent absent, but the original cause remains unproved. The unchanged collector completed inventory during cleanup. Disposal explicitly discarded generated lab data; normal drain and full acceptance remain unproved for that run. Later cases retain this failure and use the same control-plane and forwarder artifacts.

Case 14 reached its recovery observation deadline after its delivery and filter components passed. Case 34 passed its global drain and discovery, then its first recovery scaling execution failed. The original failure cause is unconfirmed; a separate unchanged diagnostic scaling execution succeeded. Both failed cases retain their failures after verified disposal of generated lab data and receive no full recovery or normal-drain credit.

The build manifest records cases 33, 13, and 35 as the completed CAJ matrix. Fresh 33 retains an unknown original parent exit and a separate successful command reconciliation. Upgrade 13 retains its original failed preflight workflow and its successful resumed workflow. Recovery 35 uses the current validation CLI. Its native run and normal cleanup passed. The outer controller failed in an independent audit that compared Azure resource IDs case-sensitively. A separate audit continuation passed after correcting that comparison and verifying 20 negative cases; the original controller and audit failures remain recorded. The CLI reuses a completed export inventory only after the original drain checks pass and protected inputs remain unchanged. Explicit failed-lab disposal recognizes a matching recovery hold while retaining ownership, export-stop, and independent residual checks. Normal cleanup retains the full drain gate. The periodic observer waits for terminal execution rows before evaluating the unchanged acceptance predicate. Runtime images, permissions, native deadlines, and fixture-helper limits remain unchanged. Conservative lifetime bounds end at verified absence. Cost observations establish availability, not final invoices, actual runtime, or a billing cap.

## Dispose of the owned lab

Save private evidence outside the checkout. Require cleanup and repeated cleanup to succeed:

```sh
python3 scripts/validate_global_resources.py down --run-dir "$LFO_VALIDATION_RUN_DIR"
python3 scripts/validate_global_resources.py down --run-dir "$LFO_VALIDATION_RUN_DIR"
```

Normal cleanup requires stopped owned exports, final all-destination drain, and checks for later writes. A durable shutdown receipt supports resumption after the control-plane group disappears. Unknown ownership, incomplete reads, foreign role references, and pending operations retain state and fail cleanup.

For a recorded failed run with disposable generated data, explicit disposal is available:

```sh
python3 scripts/validate_global_resources.py down --run-dir "$LFO_VALIDATION_RUN_DIR" --discard-failed-lab-data
python3 scripts/validate_global_resources.py down --run-dir "$LFO_VALIDATION_RUN_DIR"
```

It requires current group ownership, quiescent writers, stopped exports, and complete independent setting inventory. It records `drain_proven=false` and `functional_acceptance_credit=false` and preserves the original failure. Reset and recovery retain their drain requirements. Known fresh-reset and replay holds qualify only for a recorded fresh-transition failure.

Cleanup reconciles deployments, removes only provenance-backed grants and roles, and deletes the control-plane group before destinations and fixtures. Require authoritative absence of owned groups, settings, grants, roles, staging resources, deployment records, and uncertain creates. Independent RBAC and parent and nested source scans must pass. Retries cannot adopt recreated groups. Preserve the unrelated sentinel resource, setting, and grant across cleanup and repeat cleanup.

Recognized transient failures on explicitly read-only Azure commands get at most three retries within the original command deadline. Throttling honors exposed `Retry-After`, otherwise 60, 120, and 240 seconds. Typed name-resolution, interrupted connections, and typed exact network-unreachable errors use 1, 2, and 4 seconds. Recognized original `ServiceUnavailable` responses honor `Retry-After`, otherwise 1, 2, and 4 seconds. Security failures, generic JSON errors, unknown errors, Azure mutations, and ambiguous commands remain terminal. Retries never extend provisioning, export, drain, or deletion deadlines.

Record requested SKUs separately from observed SKU readbacks. Report conservative creation-request-to-verified-absence bounds and available private cost observations. Missing or throttled billing rows do not prove zero cost, billed runtime, a final invoice, or a billing cap.
