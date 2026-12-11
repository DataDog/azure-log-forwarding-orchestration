# Validate and release global resource support

The implementation and local checks are complete. CAJ fresh-state replay, preserved-state upgrade, and recovery acceptance remain incomplete. Wider release remains gated.

The lab uses the default `azure-integrations-testing` subscription and the Datadog credentials referenced by its private configuration. Matt Spurlin is the executing lab owner. The user approved CAJ-only completion because this project's Function Apps deployment mode is deprecated. This does not deprecate Function Apps as a log source or authorize changes to other installations. FA installation and forwarding remain unvalidated: two stopped ZIP-upload attempts timed out, and the older released FA baseline also lacks the `six` dependency already fixed in baseline source `026d73237e8b348c28db220af6be4d552cc2e824`.

Eight versioned QA blobs, six candidate/recovery images, and five isolated baseline bootstrap aliases were published with explicit approval after checks for public-repository-relevant, non-sensitive content. ETag/SHA-256 and OCI descriptor equality passed. Shared default tags and registry access policy were preserved. Publication establishes artifact identity, separately from native acceptance.

The approved CAJ acceptance rerun adds the corrected standalone Go forwarder and four exact baseline image copies under `lfoqa.azurecr.io/global-resource-support/11689e19-lookback-bootstrap`. The [build manifest](global-resource-support-builds.json) records its source patch, build version, platform digest and existing baseline copies. The three control-plane comparisons use that same forwarder as a prerequisite; the baseline, candidate and recovery control-plane artifacts retain their existing bytes. Upgrading from the old standalone Go image is outside this matrix. All five shared defaults, five older isolated aliases, registry policy and runtime grants were preserved. Full live acceptance of this combination remains pending.

Earlier full CAJ attempts remain failed or interrupted despite positive delivery phases. Fresh22 failed on a disconnected execution-history read during baseline drain. Fresh23 passed baseline delivery and shutdown, fresh-state reset and initialization, and regional/Front Door delivery. It was deliberately interrupted to correct Traffic Manager probe sequencing assumptions. Both generated labs were disposed with independent residual, repeated-cleanup, and unrelated-sentinel checks; their functional results remain failed. Fresh24 passed baseline delivery, the first quiet window, and operator-injected delayed-record ingestion, then failed on an ARM DNS read during the second quiet window. Its generated lab was independently disposed; its original full-command numeric exit remains unknown. Fresh25 matched regional exports and Datadog events, then exited with status 1 after a connection reset during an execution-history read in the first quiet window. Its generated lab was independently disposed. Fresh26 and Fresh29 also exited with status 1; Fresh27 and Fresh28 were interrupted with status -9. Fresh30 failed after a scheduled scaler execution failed; its application cause remains unknown. Fresh31 completed its functional observations, then exited with status 1 during normal shutdown when growing blobs aged past the old creation-only cursor window. The generated labs for Fresh26 through Fresh31 were independently disposed, preserving their failed or interrupted results. Fresh31 disposal explicitly discarded generated data and proves no successful final drain. The corrected forwarder described above still requires new full acceptance runs. Upgrade and recovery require successful predecessors. A case passes only after its full native command, scenario receipts, normal shutdown, independent residual scan, repeated cleanup, and unrelated sentinel checks pass. Disposal provides no functional or final lossless-drain credit.

The new cases retain finite provision/export/delete deadlines (3600/14400/3600 seconds). The separately approved fixture-only diagnostic-slot helper has a four-hour/60-attempt limit per run. Its authority covers only the exact newly created fixture. It may remove an identified allowlisted auto-added setting only while all five slots are full and ours is absent. Journal every attempt and use bounded readbacks to verify absence and preservation of the other observed settings before another removal. An uncertain readback stops removals. A separate continuation requires reconciled evidence and inherits the original start, deadline, and all prior attempts; preserve the stopped process and its uncertain journal. Expired operations cannot continue. This exception never applies to existing installations or other sources.

The harness uses one retry policy for its explicit allowlist of read-only Azure CLI operations and unambiguous REST GET requests. Typed DNS failures and aborted/reset connections receive at most three retries, with 1/2/4-second delays within the original command deadline. Throttled reads honor exposed `Retry-After` values or bounded backoff within that same deadline. Blob downloads are eligible only with an unambiguous explicit `--overwrite true`. Authentication and certificate errors remain terminal; writes, unknown operations, request bodies, and ambiguous method flags are never retried. Raw CLI errors remain withheld from receipts. These operator-read retries change no runtime grants, identities, or native acceptance/drain deadlines.

## Check the implementation boundary

`ResourceClient` admits case-insensitive `global` locations for existing supported types. `ResourcesTask` places those IDs in the configured control-plane region before initial-run serialization and periodic cache publication. Each source keeps its subscription. Regional placement, filter metadata, diagnostic category discovery, cache schemas, templates, and runtime grants stay compatible.

Both scaling and forwarding canonicalize `CONTROL_PLANE_REGION` to lowercase. Retain these fixes during recovery. An older case-sensitive scaler can delete a shared environment when configuration uses `EastUS` and the physical cache uses `eastus`. When globals are present, an empty target or `global` target must fail before cache publication. Before accepting a live case, verify that the configured physical region equals the deployed control-plane storage location; a static region-list fallback cannot establish that match.

Eligible global sources enroll automatically after upgrade. Account for their export, storage, Container Apps, and Datadog ingestion costs. Global sources share the existing destination region's capacity and scaling limits with regional sources. Record fixture SKUs and request-to-verified-absence intervals separately from billed usage. Missing or delayed cost rows prove neither zero cost nor a billing cap. A service without exportable log categories can still cause destination provisioning under existing behavior.

## Prepare an isolated lab

Use separate run directories for each mode and scenario. Provide one or two source subscriptions in one existing tenant and management group. With two subscriptions, put the control plane in B. With one subscription, the installer scope is deduplicated and both fixture groups stay separate. A single-subscription run does not establish live cross-subscription isolation. Local regression tests cover that mapping. The user approved a revised mixed-case gate for this lab: prove live filter removal/re-inclusion and shared-environment survival, and retain the local regression for the empty-region deletion guard. Excluded resources and control-plane storage retain the physical region bucket, so do not claim the live run executed `delete_region`.

Copy `scripts/global_resource_fixtures/sandbox.example.json` outside the checkout. Replace every example value. Record the existing operator identity, release owner, frozen CLI and extension versions, immutable baseline and candidate artifacts, SHA-256 digests, physical region, fresh group names, deadlines, and Datadog environment-variable references. Store credentials only in the referenced environment variables.

The optional `bootstrap_registry` passes through the pinned installer's existing `imageRegistry` parameter; the example selects `lfoqa.azurecr.io`. Omit it to retain that installer's default. Use an existing compatible registry without changing pull credentials or grants. This selects bootstrap references and does not pin their mutable tags. Capture their actual runtime artifact evidence separately; a later operator-staged task digest does not prove which bootstrap image ran.

After baseline delivery and writer quiescence, resolve all five public bootstrap tags and check each raw manifest hash against its digest. The three CAJ task tags must equal the sealed baseline. Bind the receipt to the run, configuration, and bootstrap metadata; changed, missing, or corrupt manifests fail. Anonymous challenges must use the same registry's token endpoint, service, and exact repository pull scope. Tokens stay in memory and cannot follow redirects. Live transport checks passed for all five QA references; post-bootstrap registry reads prove no runtime pull digest or full scenario acceptance.

After baseline initialization and fresh replay, pause writers and record the updater's image, private artifact-store URL, managed identity/principal, terminal execution records, and initializer digest/principal. Reject drift, incomplete executions, and changed staged versions. Keep unrelated environment values and secrets out of receipts. Fresh replay requires new executions; earlier bootstrap failures cannot satisfy it.

The harness captures console evidence for those exact executions, including early samples from active replicas. Streams use 30-second socket timeouts, a 1 MiB cap, and deadline checks between records. Retained hashes, codes, and stack-frame markers must bind the job, image, store, principal, run/configuration, collector source, and execution names. Preserve bound samples from retired executions and fetch missing samples. Require complete execution coverage and, in each retained sample, a matching manifest-read frame and `AuthorizationPermissionMismatch` together in one capture. Missing logs, conflicting codes, operator-side 403s, and unrelated errors leave denial evidence incomplete. Completed pods can be unavailable; that never proves their cause. A matching denial proves neither the sole failure cause nor a successful deployer. Current native qualification remains pending.

The pinned installer creates a forwarding resource group with the control-plane group name in each monitored subscription. The validation tool records those exact targets and rejects pre-existing groups. It does not adopt shared QA resources, register providers, add artifact-reader grants, or change the user's Azure defaults.

Use the unmodified integrations-management checkout for the selected mode:

| Mode | Required revision |
| --- | --- |
| Container Apps Jobs | `490c63e95cc46db09a5d27eff22bc546dc0af20b` |
| Function Apps | `2e79fab6378ef62fe395f7e3468cda31ef0c94c2` |

Freeze the compatible released FA baseline separately. A template revision does not pin mutable bootstrap images or zip files.

Run the local harness checks before using a sandbox:

```sh
python3 -m unittest discover -s scripts/tests -p 'test_validate_global_resources.py'
python3 -m ruff check --config control_plane/pyproject.toml scripts/validate_global_resources.py scripts/tests/test_validate_global_resources.py
python3 -m ruff format --check --config control_plane/pyproject.toml scripts/validate_global_resources.py scripts/tests/test_validate_global_resources.py
python3 -m pyright --project control_plane/pyproject.toml scripts/validate_global_resources.py scripts/tests/test_validate_global_resources.py
node --check scripts/global_resource_fixtures/server.js
python3 scripts/validate_global_resources.py preflight --config "$LFO_VALIDATION_CONFIG" --run-dir "$LFO_VALIDATION_RUN_DIR"
```

Keep run directories at `0700`. Seal nonsecret configuration, check cloud/tenant/subscriptions/operator on resumed phases, record each invocation's source SHA-256, and journal mutation intent before Azure calls. Private staging/storage observations use existing operator account-key authority; keys stay in memory and child environments, outside argv/config/evidence. Function host keys use protected temporary header files removed after operations and cleanup retries. Runtime grants stay separate. Record uncertain outcomes for reconciliation: an invisible submitted create without terminal no-effect proof remains a residual. Reusing `run` cannot dispose of a baseline; use `verify` or explicit `down`. A 403 or incomplete read never proves absence.

## Complete the live gates

Run CAJ fresh-state replay, preserved-state upgrade, and recovery as separate cases. A case passes only after its full native command, frozen scenario receipts, normal shutdown, independent residual scan, repeated cleanup, and unrelated sentinel checks pass. Installation, a task exit, publication, and disposal are separate observations. Preserve failed attempts as failed.

The harness creates B1 Web App, Front Door Standard, and Traffic Manager fixtures. `up` installs the pinned baseline, observes initialization and the deployer's private-artifact denial, pauses writers and updater, stages immutable baseline tasks, and restores only periodic schedules. `verify` proves baseline regional delivery and global rejection, stages safe candidate consumers before discovery, and completes discovery, scaling, and diagnostics through explicit barriers. It observes candidate delivery, adds a late global source for periodic discovery, then exercises provider and tag exclusion and re-inclusion. Mixed-case checks require removed exports and healthy shared infrastructure after two scaler completions. In this approved one-subscription lab, the local regression covers the empty-region deletion branch; no live `delete_region` or cross-subscription claim follows.

Keep the deployer paused during verification: private script SAS access does not grant artifact-store reads. Never add a grant or change authentication to make staging pass. Runtime source or LFO-resource-group permission failures fail acceptance. The separately identified deployer artifact-read denial requires the matching execution, manifest-read stack frame, and `AuthorizationPermissionMismatch`; a failed execution or operator-side 403 alone is insufficient.

Every controlled task needs its phase's complete staging receipt. Verify owned IDs and installed managed identities before and after execution. Stage only quiescent Manual CAJ jobs; successful execution templates must match image, container, and default entrypoint. Candidate scaling must preserve regional assignment IDs. Fresh replay uses its new initialization assignments; upgrade and recovery preserve baseline assignments.

Require these observations for every claimed route:

1. Physical resource and assignment caches, the exact owned diagnostic setting and dynamically discovered categories, exported blob, final Datadog event, marker, destination ARM ID, and timing. A successful diagnostic task does not establish setting creation: the existing silent `Resources should be in the same region` response returns false.
2. Datadog tags `forwarder:lfo`, `control_plane_id`, and `config_id`, with `originContainer` and `originBlob` matching an export in that route's destination. Another installation's marker cannot satisfy delivery. HTTP requests are journaled before sending and repeated within the existing deadline until an export matches. Queries use all-attribute search because parsed HTTP properties may hold the marker. Send unique marker requests directly to the Web App and through the AFD endpoint after their owned settings are active; retain the export and final event evidence for each route.
3. For each Traffic Manager profile's unique endpoint, fresh `Online`, `Degraded`, and `Online` API states and both induced `Down` and `Up` events in Azure blobs and Datadog. First prime the owned fixture unhealthy, then restore health to induce a fresh initial Up event. Wait for its Up export before the measured Down stimulus, then for the Down export before restoring health. Use the corresponding request time as each event cutoff; a valid event can precede the status poll that observes its state. Export readiness has separate receipts. DNS traffic is insufficient.
4. The actual initial-run script digest and identity; task and forwarder artifacts, identities, and execution records; and equal baseline/acceptance runtime grants, including inherited assignments, definitions, and scopes. Operator setup or observation access does not substitute for runtime access. Configured image references and OCI descriptors do not establish a physical pull digest.
5. Actual periodic discovery of the late source, multiple global types, provider/tag filter removal and re-inclusion, an unaffected regional route, and shared-environment survival. Claim nested traversal only for the SKU actually observed. One subscription withholds live cross-subscription isolation.

Delivery receipts bind caches, settings, exports, and ingested events to the run, configuration, collector source, and observation hashes. Each attempt invalidates its old passing result before Azure reads. Missing, stale, or mismatched evidence fails. Pre-redaction cache-byte hashes differ from redacted snapshot hashes.

Keep forwarders active while writers/updater are paused. Verify each owned forwarding job's identity type `None`, image/default entrypoint, installed scope, fixed secret references, stable configuration, and successful execution during delivery; failures in that interval fail acceptance. Exclude secret values. After candidate barriers, record a schedule window and resume periodic tasks for late-source delivery. Before collecting periodic evidence, set jobs to Manual and let active executions finish within the provisioning deadline. Require successful scheduled executions, unchanged identities and artifacts, and telemetry from that window. Later controlled runs cannot supply periodic evidence.

Classify separately only the notification API's explicit v1-disabled response and an excluded source outside all owned scopes whose absent ARM state is independently confirmed. A historically enrolled fixture cannot use that exception. Preserve severity, event/execution IDs, and absence evidence. Included, previously enrolled, or unreadable sources and permission/other runtime errors still fail. Neither exception proves notification or delivery success.

### Verify QA artifact identity

Use `qa` without provisioning a lab:

```sh
python3 scripts/validate_global_resources.py qa --config "$LFO_VALIDATION_CONFIG" --run-dir "$LFO_QA_VERIFICATION_RUN_DIR"
```

The command reads the existing `lfoqa` storage account and registry in `lfo-qa` in the control-plane subscription and writes private local evidence. Versioned blob names are `lfo/global-resource-support/<revision-first-12>-<candidate-or-recovery>/initial_run.sh` and the configured task ZIP filenames. Image repositories are `lfoqa.azurecr.io/global-resource-support/<same-version>/<resources-task|scaling-task|diagnostic-settings-task>@sha256:<digest>`. Seal digests before publication. Each ETag-bound blob download must equal its sealed local SHA-256; registry reads must match the configured OCI index and selected AMD64 manifest descriptors. Changed, missing, unreadable, or differently scoped artifacts fail. Temporary downloads are private and removed on failure; every new attempt invalidates old passing receipts.

`verify` repeats QA identity checks after scenario observations. `qa` neither publishes nor changes shared manifests/tags, registry access, or reader grants. The existing registry allows anonymous pulls; the user approved the six scoped images after their content audit. Publication equality is separate from installed artifact and functional evidence. In particular, an instrumented initialization wrapper is a different body from the published unmodified `initial_run.sh`.

### Inventory, drain, and transition

While writers are paused, the harness freezes a baseline export inventory and later a rolling inventory containing the late source before filter changes. It enumerates supported global parents and existing nested IDs without tag/provider filtering, preserves complete prior owned-setting payloads, checks destinations against assignments, and rejects unmatched owned settings. An enrolled source that disappears blocks reset or recovery preparation. Only the independent disposal scan can classify stale ARM listings as absent after a separate parent read confirms absence; present or unreadable parents remain unresolved.

Inventory and transition failures retain durable cleanup holds. `down` pauses writers and preserves sources, forwarders, destinations, and grants while unresolved holds remain. Private journal v1 migrates to v2 under the run lock; older harnesses reject v2 before Azure operations. Product cache schemas are unchanged.

Export stopping journals the complete change set before mutation and rechecks exact owned names, saved payloads, and current destinations. It deletes feature-added global settings or restores modified settings to their full prior payloads, then checks regional and untouched exports. A retry can reconcile a committed deletion whose response was lost. Changed payloads, uncertain ownership, or incomplete readback retain destinations; stopping exports alone never authorizes deletion or scaler resumption.

Drain uses twice the largest measured stimulus-to-blob delay, rounded up, with a 120-second minimum. Every claimed global fixture needs measured timing. It samples all visible inputs at assigned destinations, requires acknowledged bytes, zero dead letters, and a successful forwarding execution after export stopping, and rejects disappearing blobs or regressing lengths/cursors. Delivery polling preserves native byte acknowledgements every five minutes. The forwarder keeps blobs eligible when either creation or modification falls within its existing two-hour lookback, so late appends to older blobs retain their cursors. An absent cursor can use a saved complete native acknowledgement only after both timestamps fall outside that window and storage ID, path, ETag, length, last-modified time, and known creation time remain unchanged. Raw cursor observations and the prior acknowledgement hash remain in the receipt. Never modify or restore cursors to pass drain.

After an initial quiet window, the harness writes a distinct synthetic JSON line into a new private container in an owned destination, observes its own-route Datadog event and byte acknowledgement, and requires another quiet window. This is an operator-injected delayed-buffer rehearsal, separate from native export evidence. A final complete export inventory and buffer recheck must pass. Unknown evidence or unclassified writes retain the hold. These finite observations do not establish an upper bound on future Azure export delays.

Global recovery can acknowledge continuing regional inputs through recorded byte cutoffs; a separate regional-retention hold prevents full scope deletion. Full lab shutdown instead stops all inventoried owned fixture exports and requires all visible bytes acknowledged. Its destination catalog derives from actual paired forwarding jobs and storage accounts in confirmed owned scopes, including unassigned pairs; missing assigned destinations or incomplete pairs fail. Baseline regional timing can establish this full-shutdown window before globals are admitted.

Fresh reset is restricted to a paused `fresh` scenario after full drain. It seals a destination/cache manifest, archives recognized cache blobs with ETags and SHA-256 values, and deletes only inventoried forwarding jobs/storage accounts and cache blobs. Cache deletion is conditional on the archived ETag. Changed archives, unexpected outputs, cache rewrites, or reappearing forwarding names fail. Verify empty caches, absent destinations, and preserved control-plane resources, identities, grants, and managed environments. An interrupted reset retains its manifest and hold; upgrade and recovery cannot reset.

Fresh replay stages candidate consumers with writers/updater paused, removes only the completed owned initial-run script, and submits the exact pinned `initial_run.bicep` with the same identity, storage account, and forwarder image. It records empty state before submission, module and downloaded-script hashes, and initialization telemetry sharing one execution ID. Placed caches and owned routes must be observed before periodic writers. Require the newly observed updater execution to terminate, its own private-artifact denial witness, and unchanged staged versions. A lost create response resumes observation of the same deployment; failed or canceled deployments remain failed. `verify` can resume a recorded fresh transition with retained cleanup holds. This proves fresh-state replay, separately from native first-bootstrap candidate distribution.

Recovery stages safe consumers first, stops/restores inventoried global exports, drains, and completes reverted discovery. Before scaling, verify global removal and the included regional control, then repeat export inventory and drain fencing. Complete scaling twice and verify global assignment pruning with unchanged regional IDs before diagnostics. Prove regional delivery again. Keep schedules/updater paused; a failed rehearsal retains its recovery hold, and successful global recovery retains regional destinations until full lab shutdown.

Explicit body-free ARM REST GETs retry a CLI-reported HTTP 429 at most three times inside the original command deadline. Honor exposed `Retry-After`; otherwise wait 60, 120, and 240 seconds. Writes, permission failures, and other errors do not use that path. Drain keeps its five-second cadence, finite deadline, quiet windows, and final fences. Execution-history polling through `az containerapp job execution list` separately retries the observed `Connection aborted`/`RemoteDisconnected` failure at most three times, waiting 1, 2, and 4 seconds inside the original command deadline. Other commands, permission failures, and other error classes retain their existing failure behavior.

Before teardown, `scenario-observations` freezes runtime, delivery, bootstrap, staging, periodic, filter, mixed-case, QA, and unchanged-grant receipts. Recovery also needs ordered pruning and export/drain/delayed-buffer receipts; fresh replay needs initialization before periodic writers. These prove no release readiness, native candidate distribution, teardown, or mutable-image pull digest. FA paused ZIP staging/installed-byte proof remains outside the approved CAJ-only completion scope.


## Pause and restore controlled deployments

Inventory exact resource IDs first. Keep forwarding jobs active through upgrade and recovery. These commands apply only to deployments operated by an authorized owner with existing access.

For each of the three Function Apps, stop the app and wait until ARM reports `Stopped`:

```sh
az functionapp stop --ids "$TASK_APP_ID"
az resource show --ids "$TASK_APP_ID" --query properties.state
```

For each CAJ periodic task and the CAJ deployer in either mode, save its existing scheduling configuration without secrets. Save a REST PATCH body containing `properties.configuration.triggerType` and the matching trigger configuration. Pause the job with the Manual body below, then stop its executions:

```json
{"properties":{"configuration":{"triggerType":"Manual","manualTriggerConfig":{"parallelism":1,"replicaCompletionCount":1}}}}
```

```sh
az rest --method patch --url "${ARM_ENDPOINT}${JOB_ID}?api-version=2026-01-01" --body @manual-trigger.json
az containerapp job stop --ids "$JOB_ID"
az containerapp job execution list --subscription "$CP_SUBSCRIPTION_ID" --resource-group "$CP_RESOURCE_GROUP" --name "$JOB_NAME"
```

For the periodic-evidence boundary, omit `az containerapp job stop` and let active executions finish. Failed or stopped executions in the observed schedule window fail acceptance. Other pauses keep the stop step. Poll until every execution is terminal within the provisioning deadline. Check again after the schedule change to establish a stable boundary. Stop the updater before changing artifacts. The harness requires Manual readback and two stable observations across the full writer set before staging. A successful PATCH or an empty single observation does not establish quiescence.

Install and verify the lowercase-canonicalized scaler and forwarder before allowing new discovery to run. A shared tag or concurrent task-image updater is insufficient. For controlled upgrades, keep writers paused until the installed consumer versions are verified. Do not resume an updater whose selected manifest can reinstall unsafe consumers.

Restore only the three periodic task schedules after verification:

```sh
az rest --method patch --url "${ARM_ENDPOINT}${JOB_ID}?api-version=2026-01-01" --body @saved-trigger.json
az functionapp start --ids "$TASK_APP_ID"
```

Use the command for the relevant mode. Keep the deployer Manual throughout the validation cell. Record actual requests, responses, execution IDs, and completion times. Broader updater-managed promotion requires demonstrated consumer-first installation or authoritative proof that all targeted configurations are already lowercase. Stop promotion if neither can be established.

## Rehearse recovery before promotion

Prefer a forward fix when ownership or drain completeness is uncertain. Customer updater-managed deployments are not a centrally pausable fleet. Publishing an old resources task can remove global IDs while leaving active exports.

1. Record the control-plane ID, subscriptions, physical region, exact writers, updater, forwarding jobs, caches, artifact versions, and full prior owned settings. Determine global identity from ARM source or parent location. Keep a manifest of every feature-added or modified setting and destination, including sources added after the initial snapshot.
2. Quiesce the updater, resources task, scaler, and diagnostics. Keep forwarders running. After quiescence, completely enumerate supported global parents and existing nested traversal, including filtered sources. Reconcile actual settings against the prior and rolling inventory. A deleted source, partial listing, unknown payload, or uncertain ownership blocks destructive cleanup and scaler resumption.
3. Derive the exact owned name as `(datadog_log_forwarding_ + CONTROL_PLANE_ID).lower()`. Read each inventoried source setting. Delete only feature-added settings with that exact name and the manifest's current destination. Restore modified pre-existing settings to their saved complete payloads. Preserve regional, customer, and other deployments' settings. Stop on any mismatch.

```sh
az monitor diagnostic-settings show --subscription "$SOURCE_SUBSCRIPTION_ID" --resource "$SOURCE_ID" --name "$OWNED_SETTING_NAME"
az monitor diagnostic-settings delete --subscription "$SOURCE_SUBSCRIPTION_ID" --resource "$SOURCE_ID" --name "$OWNED_SETTING_NAME"
az rest --method put --url "${ARM_ENDPOINT}${SOURCE_ID}/providers/Microsoft.Insights/diagnosticSettings/${OWNED_SETTING_NAME}?api-version=2021-05-01-preview" --body @prior-setting-put-payload.json
```

Use deletion or restoration only after the manifest checks above. The restoration file contains the saved setting properties, including all original destinations and category selections.

4. Measure delayed Azure writes, Datadog acknowledgements, `dd-forwarder/cursors.json`, and `dd-forwarder/deadletterqueue.json` at each retained destination. Establish a cutoff from measured export latency and source markers. Rehearse a delayed write. Account for all writes, pending cursor work, and dead letters through that cutoff. If completeness is uncertain, retain destinations and forwarders and keep cleanup paused. Never clear cursors to force replay.
5. Use the separately built and QA-tested recovery artifact. It restores pre-feature global rejection in `resource_client.py` and retains both lowercase consumer fixes. Keep schedules paused. Run reverted discovery to completion and verify global IDs are absent from the resource cache. Before any scaler run, require the complete reconciled inventory, stopped or restored exports, no dangling feature-added setting, accepted drain, a healthy regional control route, and the verified safe scaler. Then run scaling to completion and verify global assignment pruning and unchanged regional assignments. Resume diagnostics only after both completion barriers pass. Diagnostics otherwise defaults missing resource entries to included and can recreate exports from stale assignments.
6. Repeat the regional-control and dangling-setting checks after resumption as confirmation. Restore schedules and the updater only when their selected artifacts retain safe consumers. Preserve current cursor progress and reconcile any restored cache against current assignments.

Do not run `control_plane/scripts/remove_diagnostic_settings.py` or generic uninstall for feature recovery. That script deletes generic-prefix settings across a subscription.

## Build and identify the recovery candidate

Build in an isolated source copy of the exact feature revision. Restore the original admission predicate for global locations and retain the scaler and forwarder `.lower()` reads. The [recorded patch](global-resource-support-recovery.patch) restores the admission predicate for the source revision in the build manifest. Never revert the active feature checkout to build recovery artifacts.

Use `ci/scripts/control_plane/build_tasks.sh`, `ci/scripts/control_plane/build_initial_run.py`, and the existing task Dockerfiles. Set a distinct version with `ci/scripts/control_plane/set_version.sh`. Verify rejection of global sources and the retained mixed-case consumer behavior. Feature-admission tests intentionally do not pass against recovery discovery.

Build every task image with `--platform linux/amd64`, matching CI. Inspect the resulting platform and run its source, version and behavior checks before publication. For OCI indexes, record both the index descriptor and the selected AMD64 manifest descriptor. The index identifies the configured artifact; the platform descriptor identifies its selected image. Keep these digest types distinct when recording runtime pull evidence.

The [build manifest](global-resource-support-builds.json) records the source revision, recovery patch hash, zip SHA-256 values, QA blob URLs/ETags and verified registry digests. All eight ETag-bound downloads matched their sealed local bytes, and all six registry index digests matched their configured artifacts. Content checks reconstructed the blobs from public source and scanned every image layer, configuration and attestation; dependency matches were verified against public wheel source or compiled code. Private staging and actual runtime image observations must still match these exact artifacts. The recovery candidate has not passed its functional QA rehearsal, so `qa_tested` remains false and AC6 remains unmet.

Public zip and image-manifest promotion uses the existing manual `publish-tasks` and `publish-task-images` jobs. This implementation does not authorize those jobs.

## Dispose of the owned lab

Save redacted evidence outside the checkout before teardown:

```sh
python3 scripts/validate_global_resources.py down --run-dir "$LFO_VALIDATION_RUN_DIR"
python3 scripts/validate_global_resources.py down --run-dir "$LFO_VALIDATION_RUN_DIR"
```

The journal supports interrupted cleanup. It cancels recorded ARM deployments and descendants, removes only grants with deployment provenance, removes the owned custom start role before its scope, and deletes the control-plane group before destinations and fixtures. Unknown ownership, foreign role references, failed reads, or pending operations retain state and fail cleanup. Retry with the same run directory after resolving `residuals.json`.

Before removing an installed runtime's grants or groups, cleanup stops all owned fixture exports, drains every observed destination, checks for writes since the accepted drain, and verifies that exports remain stopped. This applies to fresh, upgrade, and recovery runs. A durable receipt binds the completed shutdown to the run and configuration so interrupted group deletion can resume after the control-plane group is gone. A partial installation or missing export-latency evidence retains the lab for reconciliation.

For a failed `run`, you can explicitly discard its disposable generated lab data:

```bash
python3 scripts/validate_global_resources.py down --run-dir "$LFO_VALIDATION_RUN_DIR" --discard-failed-lab-data
python3 scripts/validate_global_resources.py down --run-dir "$LFO_VALIDATION_RUN_DIR"
```

This option requires the recorded run failure, current ownership of every lab group, quiescent writers, stopped fixture exports, and a complete independent setting inventory. It records `failed-lab-disposal` with `drain_proven=false` and `functional_acceptance_credit=false`. The original failure remains recorded. Exact grant cleanup, control-plane-first deletion, residual checks, and protection of replacement groups still apply. Known fresh-reset/replay holds qualify only for a recorded fresh-transition failure. Fresh reset and recovery retain their drain requirements. Explicit disposal passed on failed runs19/20; their full functional results remain failed. Run21 needed only ordinary cleanup because no runtime was installed.

Require authoritative absence of every recorded group, staging account, assignment, custom role, deployment, and pending create. The harness independently scans RBAC and derives supported parent/nested source types from the product constants for its exact-name setting scan. It retains unmatched owned objects and fails an incomplete scan. Installer group cleanup also requires the current group's latest successful write to match a recorded deployment correlation. Repeating cleanup after verified disposal never mutates recreated groups. Disposal after the failed FA and CAJ labs exercised installer cleanup and the independent nested-source scan; candidate and recovery acceptance remain incomplete. Preserve an unrelated sentinel resource, setting, and grant across repeated cleanup. A successful lab disposal does not turn a failed recovery rehearsal into a passing one.

When group deletion has already removed nested deployment records, a retry can reuse the prior complete reconciliation only with recorded group-deletion intent, authoritative absence of every owned group, and matching terminal correlations for surviving deployments. New deployment submissions invalidate that history. The independent RBAC and source-setting scans still run before deployment metadata is removed.
