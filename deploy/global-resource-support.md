# Validate and release global resource support

Release remains gated. Local tests establish discovery, placement, and cache behavior. They do not establish Azure export, runtime permissions, private artifact installation, or rollback safety.

The user selected the default `azure-integrations-testing` subscription for sandbox execution and the Datadog credentials exported by `~/.profile`. Matt Spurlin is the executing lab owner. Eight versioned QA blobs and six candidate/recovery images have been published under explicit approval, conditional on public-repository-relevant or otherwise non-sensitive content. Content checks and QA byte/digest equality passed. Functional native acceptance and production promotion remain gated. Record each live cell's actual outcome before changing its acceptance status.

The released FA baseline inspected in the lab failed during initial-run import because `azure-mgmt-notificationhubs==8.0.0` imports undeclared `six`. Its downloaded script digest was verified. Pre-feature source revision `026d73237e8b348c28db220af6be4d552cc2e824` already includes the dependency fix. A baseline built from that source is a separate compatibility cell; it does not establish upgrade compatibility with the older released artifact.

The source-built FA baseline's initial run succeeded in the December 4, 2026 lab attempt. The first paused baseline zip upload then exceeded its 900-second deadline, leaving FA installation and forwarding acceptance unproved. That run used validation source `3d9faa737214915f95e70a1c0a1c89e7d128fb3a`; later observer and artifact-binding changes have local coverage only. Cleanup completed an independent 1,085-source scan with zero owned residuals. Repeated cleanup exited successfully with zero new mutations, and the unrelated resource, diagnostic setting and grant matched their recorded pre-cleanup values after both passes. Successful disposal does not satisfy the failed FA cell. Withhold that cell without a configuration or grant workaround.

A CAJ baseline attempt using validation source `3252a4ce33ad6c5c582e2496e0d487abc19feeb4` failed with `DeploymentScriptACIProvisioningTimeout` on `initialRun`. Executed initial-run bytes, operator-staged baseline artifacts and candidate forwarding were not proved. A separate deployer execution supplied a live private manifest-read denial witness and later failed; that observation does not explain the initial-run container timeout or establish a successful bootstrap. Disposal passed a 1,085-source independent scan with zero owned residuals. Repeated cleanup left all 48 mutation-journal operations unchanged, and the unrelated resource, setting and grant matched before and after both cleanup passes. The CAJ cell remains failed.

A subsequent CAJ run using validation source `70f5e96f07310b0e36d97adb158ea6bfba839f5d` completed installation, verified the initialization script digest and identity, bound the updater's private-manifest denial to its final failed executions, and staged the baseline task images. Its first delivery probe failed while `assignments.json` was absent; a read-only snapshot found `resources.json` present. No baseline or candidate forwarding was proved. The readiness probe now waits within the existing delivery deadline for both cache blobs before downloading them. Unknown existence responses and CLI failures still fail the probe; existing assignment and exact owned-setting checks remain required. This correction has local regression coverage and still needs a complete native acceptance run.

## Check the implementation boundary

`ResourceClient` admits case-insensitive `global` locations for existing supported types. `ResourcesTask` places those IDs in the configured control-plane region before initial-run serialization and periodic cache publication. Each source keeps its subscription. Regional placement, filter metadata, diagnostic category discovery, cache schemas, templates, and runtime grants stay compatible.

Both scaling and forwarding canonicalize `CONTROL_PLANE_REGION` to lowercase. Retain these fixes during recovery. An older case-sensitive scaler can delete a shared environment when configuration uses `EastUS` and the physical cache uses `eastus`.

Eligible global sources enroll automatically after upgrade. Account for their export, storage, Container Apps, and Datadog ingestion costs. Global sources share the existing destination region's capacity and scaling limits with regional sources. A service without exportable log categories can still cause destination provisioning under existing behavior.

## Prepare an isolated lab

Use separate run directories for each mode and scenario. Provide one or two source subscriptions in one existing tenant and management group. With two subscriptions, put the control plane in B. With one subscription, the installer scope is deduplicated and both fixture groups stay separate. A single-subscription run does not establish live cross-subscription isolation. Local regression tests cover that mapping. The user approved a revised mixed-case gate for this lab: prove live filter removal/re-inclusion and shared-environment survival, and retain the local regression for the empty-region deletion guard. Excluded resources and control-plane storage retain the physical region bucket, so do not claim the live run executed `delete_region`.

Copy `scripts/global_resource_fixtures/sandbox.example.json` outside the checkout. Replace every example value. Record the existing operator identity, release owner, frozen CLI and extension versions, immutable baseline and candidate artifacts, SHA-256 digests, physical region, fresh group names, deadlines, and Datadog environment-variable references. Store credentials only in the referenced environment variables.

The optional `bootstrap_registry` passes through the pinned installer's existing `imageRegistry` parameter; the example selects `lfoqa.azurecr.io`. Omit it to retain that installer's default. Use an existing compatible registry without changing pull credentials or grants. This selects bootstrap references and does not pin their mutable tags. Capture their actual runtime artifact evidence separately; a later operator-staged task digest does not prove which bootstrap image ran.

After baseline delivery and writer quiescence, verification resolves the five installer image tags through anonymous registry manifest reads and checks each raw content hash against its reported digest. In CAJ mode, the three task tags must match the sealed immutable baseline. A missing read, corrupt manifest or changed task tag fails this observation. The receipt binds the bootstrap metadata, run and configuration. It records post-bootstrap registry resolution, without claiming the digest pulled by a bootstrap execution. This collector has local coverage; native qualification is pending.

Anonymous ACR reads may first return a bearer challenge. The reader accepts only the same registry's token endpoint, service and exact repository pull scope. It keeps that anonymous token in memory and uses a header that redirects cannot forward. The transport helper has passed live reads of all five QA bootstrap references with their raw manifest hashes unchanged from the pre-install resolution. This validates the registry read protocol; full bootstrap and scenario acceptance remain incomplete.

After baseline initialization and fresh replay, the paused harness records the updater's actual image reference, private artifact-store URL, managed identity and terminal execution records, along with the initialization script and its actual identity principal. It rejects configuration/identity drift and incomplete execution evidence without saving unrelated environment values or secrets. This is metadata observation: a mutable image reference does not prove the pulled digest, and a failed execution does not prove an expected artifact-read 403.

The harness also attempts a bounded console read for those exact updater executions through the existing Container Apps log API. It keeps the authorization token in memory and records hashes, error-code markers and manifest-read stack-frame markers rather than raw messages. Only a failed execution with both the matching manifest-read frame and `AuthorizationPermissionMismatch` supports the private-artifact denial observation. Missing logs, an operator-side 403 and unrelated runtime errors leave that proof incomplete. Fresh replay selects its newly observed executions; an older bootstrap failure cannot satisfy the replay gate. This observer has local coverage and still needs native proof.

AzureCloud advertises its log endpoint under `azurecontainerapps.dev`, separate from application domains, as described in [Container Apps networking](https://learn.microsoft.com/en-us/azure/container-apps/networking#portal-dependencies). If the live replica list is empty, the observer can try exact replica names recorded in the same execution's `detailedStatus`. Completed pods may already be unavailable: a live read of both recorded run07 replicas returned 404. This leaves their failure cause unproved.

During baseline installation and fresh replay, deployment polling also attempts a bounded stream from active bootstrap replicas. It retains hashes and error/frame markers in the same journal. Those samples remain provisional until the final observation matches the job, image, private store, principal, configuration digest, collector source and exact execution names. Fresh replay excludes prior executions. A matching sample from an execution that ultimately failed records an observed artifact denial; it does not establish the sole failure cause or a successful deployer. A denial witness must include the matching frame and code in one capture. Combining reads preserves conflicting error codes. Streams use 30-second socket timeouts and a 1 MiB byte limit, with a deadline checked between records. This early capture has local regression coverage; native acceptance remains incomplete.

Finalization retains matching live samples from retired executions and fetches only executions that still lack a sample. This supports a scheduled bootstrap execution followed by one started during initialization. The combined proof still requires complete execution coverage and a separate denial witness in every retained sample. Missing supplemental logs or conflicting error codes leave denial evidence incomplete. This combination path has local regression coverage.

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
node --check scripts/global_resource_fixtures/server.js
python3 scripts/validate_global_resources.py preflight --config "$LFO_VALIDATION_CONFIG" --run-dir "$LFO_VALIDATION_RUN_DIR"
```

Keep the run directory private with mode `0700`. The tool seals its nonsecret configuration, checks cloud, tenant, subscriptions, and operator on resumed phases, and writes mutation intent before each Azure command. Private staging and storage observations use the operator's existing account-key read authority. Storage keys stay in process memory and child environments, outside argv, config, and evidence. Function host keys use protected temporary header files, which are removed after each operation and during cleanup retries. Each new harness invocation records its source SHA-256 in the private journal. Runtime roles remain separate. It records uncertain outcomes for later reconciliation. A submitted create that remains invisible has no terminal no-effect proof and stays a residual. Reusing `run` cannot dispose of an existing baseline; use `verify` or explicit `down`. A 403 or incomplete observation never establishes absence.

## Complete the live gates

The tool prepares upgrade, fresh-state replay and recovery rehearsals, including B1 Web App, Front Door Standard, and Traffic Manager fixtures. `up` installs the pinned baseline, pauses periodic writers and the deployer, and stages the configured immutable baseline. `verify` stages candidate consumers before discovery, runs discovery, scaling, and diagnostics through explicit completion barriers, checks their cache/export effects before periodic resumption, then observes blobs and Datadog events and adds a late global source. It also exercises CDN-provider exclusion/re-inclusion and tag exclusion/re-inclusion with mixed-case task configuration, checks actual export removal and the regional control route, and verifies that the shared environment survives two scaler completions. These filter adapters still need live proof. Controlled CAJ runs wait for the exact execution to succeed. Controlled FA runs wait for fresh runtime telemetry, drain the host to zero outstanding invocations/retries, and stop the app before the next writer. These native completion adapters still require live proof. The deployer remains paused during verification because private script SAS access does not authorize its artifact reads.

Controlled runs require a complete staging receipt for their intended phase. The collector checks the task's owned resource ID and installed managed identity before and after execution. For CAJ it also checks the paused job and exact successful execution templates against the configured image, container and default entrypoint. For FA it checks installed package bytes while stopped before starting and after draining and stopping. Receipts retain these observations without container environment values. These bindings have local coverage; native artifact and identity acceptance remains incomplete.

Delivery receipts bind each phase's cache snapshots to the exact setting, exported-blob and ingested-event observations for every included source. They retain run/configuration/source identities and observation hashes. Traffic Manager's reused endpoint marker cannot substitute for that phase's stimulus and receipts. A new attempt invalidates its previous passing result before reading Azure, and missing or failed observations leave the phase incomplete. These receipt bindings have local coverage; they do not establish live forwarding or complete the final acceptance gate.

Forwarder observations keep forwarding active while control-plane writers and updater are paused. They check the owned job's existing identity type `None`, expected image/default entrypoint, installed scope and fixed secret references without recording secret values. They require a matching successful execution from the delivery phase and stable job configuration before and after observation; a failed execution in that interval fails the check. These checks have local coverage and read-only service-shape evidence; own-lab qualification remains pending. Configured mutable image tags are not proof of actual pulled digests.

FA staging uses `az webapp deployment source config-zip --track-status false`, the CLI wrapper for the binary SCM upload used by `DeployerTask.upload_function_app_data`. Startup tracking is disabled while the app is stopped. Installed-byte observation uses the operator's existing App Service AAD token, held only in memory. Reactivation invalidates the paused state, and a final stable writer check precedes the staging receipt. These command/authentication contracts have local coverage; paused upload and SCM byte reads still require native proof.

This is incomplete acceptance automation. `verify` returns a failure after recording observed delivery because the remaining release gates are unmet. Fresh-state scenarios reset only their owned lab after baseline delivery and full shutdown. Recovery scenarios require their configured immutable recovery artifacts. Do not treat a fixture deployment, task exit, operator-created setting, or successful cleanup as a passing acceptance cell.

Use `qa` to verify published candidate/recovery bytes without provisioning a lab:

```sh
python3 scripts/validate_global_resources.py qa --config "$LFO_VALIDATION_CONFIG" --run-dir "$LFO_QA_VERIFICATION_RUN_DIR"
```

This command only reads Azure and writes private local evidence. It expects the existing `lfoqa` storage account and registry in `lfo-qa` in the control-plane subscription. Versioned blob names are `lfo/global-resource-support/<revision-first-12>-<candidate-or-recovery>/initial_run.sh` and the configured task zip filenames. Image repositories are `lfoqa.azurecr.io/global-resource-support/<same-version>/<resources-task|scaling-task|diagnostic-settings-task>@sha256:<digest>`. Seal the built image digests in the configuration before publication. The command downloads each configured blob with its exact ETag, compares it with the sealed local SHA-256, and reads each configured registry digest. Missing, changed, unreadable or differently scoped artifacts fail. Temporary downloads are private and removed on failure. A new attempt invalidates prior passing receipts before reading QA.

`verify` repeats this check after scenario observations; a matching QA receipt alone does not satisfy the remaining runtime/bootstrap or release-matrix gates. The command does not publish artifacts, change manifests, create reader grants, or change registry access. The selected QA registry has `anonymousPullEnabled=true`. The user explicitly approved that exposure for the six scoped images, subject to the content check. Publication used new versioned paths and repositories; existing shared blobs, tags and registry policy were unchanged. Anonymous reads verified the published OCI index and selected AMD64 manifest bytes against their expected digests.

Verification can return successfully only after collecting its required delivery, forwarding-artifact, scheduled-task, filter, mixed-case, bootstrap, staging, QA and unchanged-grant receipts. Candidate scaling must preserve the established regional assignment IDs. Fresh replay additionally requires initialization before periodic writers and its own observed private-artifact denial; recovery requires the ordered task barriers and export/drain/delayed-buffer observations. The final check runs while writers remain paused and rechecks installed artifacts and runtime grants. It freezes the receipt bundle in `scenario-observations`, before disposal can replace rolling cleanup observations. Missing or mismatched evidence leaves that result incomplete. This completion check has local coverage only. Its scope is one scenario's functional observations before teardown; it explicitly leaves release readiness, verified teardown, native first-bootstrap candidate distribution and mutable-image pull-digest claims false. A complete release still requires the applicable matrix, disposal and promotion gates.

Before the filter rehearsal, the verifier samples every assigned destination's current input blobs, persisted byte cursors, dead-letter count, and forwarding-job executions. It reads all containers except those ignored by the actual forwarder source, checks inventory stability across the sample, and records pending bytes without saving dead-letter payloads. Snapshot/version ambiguity and cursors beyond the observed blob length fail the observation. This is a point-in-time buffer observation; it does not establish the delayed-write cutoff or drain completion required for reset or recovery.

The verifier also captures an immutable baseline export inventory while writers are paused, then a rolling inventory including the late source before filter changes. Each snapshot enumerates supported global parents and nested IDs without applying tag/provider filters, preserves complete prior owned-setting payloads, verifies current destinations against assignments, and rejects an unmatched owned setting. An enrolled source that disappears blocks reset/recovery preparation. The independent disposal scan may classify a stale ARM listing as absent only after a separate read confirms that its parent no longer exists; present or unreadable parents remain unresolved. Native read-only enumeration exercised this path for six stale Web Apps in the selected subscription. The export snapshots themselves still need live acceptance.

Export inventory starts a durable cleanup hold. A complete snapshot clears its hold; failure or interruption keeps it. `down` pauses control-plane writers and retains sources, forwarders, destinations, and grants while any hold remains. It does not clear a hold automatically. Reconcile the source/export ownership and required drain evidence before resuming cleanup. The CLI migrates private journal v1 to v2 under the run lock; older harness versions reject v2 before Azure operations, so they cannot silently ignore retention. Product cache schemas remain unchanged.

The internal export-stop helper records its full change set before mutation, rechecks exact owned names and observed destinations, deletes feature-added global settings, and restores saved payloads for modified owned settings. It checks the regional and other untouched exports afterward. Retries repeat the inventory and can reconcile a committed deletion whose response was lost. Unknown ownership, changed payloads, and incomplete readback retain destinations. Successful export stopping also retains a separate drain hold; this helper does not authorize destination deletion or scaler resumption. It has local regression coverage and is integrated into the recovery scenario; live proof remains incomplete.

The internal drain helper requires a measured stimulus-to-blob observation for every global fixture. Its quiet window is twice the largest measured delay, rounded up, with a 120-second minimum. It observes all visible inputs at every assigned destination, requires acknowledged bytes, an empty dead-letter queue and a successful forwarding execution after export stopping, and refuses disappearing blobs or regressing lengths/cursors. After an initial drained observation, it writes a distinct synthetic JSON-line record into a new private container in an owned destination, observes its Datadog event, and requires its cursor acknowledgement and another quiet window. This is an operator-injected delayed-buffer rehearsal, separate from native diagnostic-export evidence. A final complete export inventory and buffer recheck must also pass. Unknown evidence or unclassified writes retain the drain hold. Known regional inputs are acknowledged through recorded byte cutoffs while their routes continue writing. A separate regional-retention hold prevents full scope deletion after this global drain. Full destination drain requires all inventoried owned exports to be stopped and all visible bytes acknowledged. These finite observations do not guarantee an upper bound on future Azure export delays. The helper has local coverage and is integrated into recovery; live drain acceptance remains incomplete.

The recovery rehearsal stages safe recovery consumers with writers and updater paused, stops/restores inventoried global exports, drains, and completes reverted discovery. It verifies global removal and the included regional control before scaling, repeats the export inventory and drain fence, then completes scaling twice. It requires global assignment pruning and unchanged regional assignment IDs before diagnostics, then proves regional delivery again. Schedules and updater remain paused. A failure retains a durable recovery hold; successful global recovery retains the regional-destination hold until full owned-lab shutdown/drain. These sequence gates have local coverage. Live recovery, QA artifact identity, full shutdown and release acceptance remain incomplete.

Full owned-lab shutdown has a separate export scope. It deletes exact owned settings on the created fixture sources, preserves their prior payloads in the journal, and requires all visible inputs to drain. Its destination catalog comes from actual paired forwarding jobs and storage accounts in confirmed owned scopes, includes unassigned pairs, and rejects missing assigned destinations or incomplete pairs. Baseline regional export timing can establish the full-shutdown window before globals have ever been admitted. Successful recovery uses this shutdown before final disposal; an unknown observation keeps the scopes and grants. These adapters have local coverage; the fresh adapters described below have local coverage, and live full-shutdown proof remains incomplete. Full shutdown stops regional exports as well as global exports, uses measured timing for sources that actually exported, and permits its delayed test through a regional destination when the baseline rejected all globals.

Fresh reset is restricted to a paused `fresh` scenario. It seals an exact destination/cache manifest after full drain, archives recognized cache blobs with their ETags and SHA-256 values in the private run directory, and deletes only those forwarding jobs/storage accounts and cache blobs. Cache deletion uses the archived ETag. The reset rejects changed archives, unexpected outputs, cache rewrites and forwarding names that reappear after verified deletion. It verifies empty caches, absent destinations and preserved control-plane resources, identities, grants and managed environments. An interrupted reset retains its manifest and hold for retry; upgrade and recovery scenarios cannot reset.

Fresh replay stages candidate consumers while writers and updater remain paused, removes only the completed owned initial-run script, and deploys the exact pinned `initial_run.bicep` with the same identity, storage account and forwarder image. It records actual empty-cache/output observations before submission, the submitted module hash, the downloaded candidate script hash and fresh resources/scaling/diagnostic telemetry sharing one execution ID. It captures placed caches and actual owned routes before periodic writers. It waits for a new updater execution to terminate and rechecks staged candidate versions. A lost create response resumes observation of that deployment rather than submitting initialization again against partial caches. `verify` can resume a recorded fresh transition, including a retained cleanup failure. A canceled or failed deployment remains failed. Native first-bootstrap distribution and classification of the updater's private-artifact failure are separate gates. These adapters have local coverage; live fresh-state acceptance remains incomplete.

Implement and demonstrate the remaining gates against the owned lab:

1. Verify the actual downloaded initial-run script digest, bootstrap image digests, installed task versions, initial-run identity, periodic task identities, forwarder identity, and deployer execution history. Record the private-artifact deployer's expected 403 separately from runtime source or LFO-resource-group failures. Runtime 403s fail acceptance.
2. Compare actual assigned and inherited roles, definitions, and scopes before and after the candidate switch. The harness rechecks installed principal IDs and compares their assignments plus assignments within the owned scopes and referenced definitions; unrelated subscription changes do not fail that comparison. Include setup and observation authority separately. Require the same baseline grants for each mode. Resolve every extra grant before continuing.
3. Prove baseline regional forwarding and global rejection. Preserve all caches and destinations for upgrade and recovery cells. For the fresh-state cell only, stop the exact owned baseline exports, drain the lab, archive its caches and destinations, and verify their absence before replaying the same pinned `initial_run.bicep` with candidate artifacts and the existing identity. Report this as fresh-state initial-run replay. Native first-bootstrap candidate distribution needs separate evidence.
4. Prove FA zip upload works while the apps are stopped and triggers do not execute. Prove CAJ Manual mode, execution termination, and schedule restoration. Include the CAJ deployer in both modes. Never add a grant or change authentication to make staging pass.
5. Exercise provider and tag exclusion and re-inclusion, actual periodic discovery of a late global source, multiple global types, both source subscriptions, and supported nested traversal where the SKU exposes it. Retain an unaffected regional route. Missing nested-SKU evidence withholds that claim.
6. Use mixed-case configuration only after safe consumers are active. Exclude every B global, including late sources. Wait for discovery and scaling to complete, then run scaling again with an empty initial configuration. Verify excluded metadata and removed exports while the exact shared control-plane environment and tasks remain healthy. Filtered IDs remain available for diagnostic cleanup under existing assignment behavior. Re-include sources and prove delivery returns. The approved lab gate uses the local regression for the empty-region deletion branch.
7. For every claimed source, retain the physical resource cache, assignment, exact owned setting and dynamic categories, exported blob, final Datadog event, marker, destination ARM ID, and timing. For Traffic Manager, require fresh `Online`, `Degraded`, and `Online` API states plus exported and ingested `Down` and `Up` events for each profile's unique endpoint. DNS traffic alone is insufficient.

The existing silent `Resources should be in the same region` response returns false. Inspect the actual setting and export to diagnose it. This feature adds no diagnostic error-policy change.

The evidence collector retains two narrowly identified diagnostic-task environment issues: the Datadog notification API's explicit v1-disabled response, and a failed lookup of an excluded source outside all owned scopes that an independent ARM read confirms is absent. A historically enrolled fixture cannot use this exception. The evidence preserves the original severity, event and execution IDs, and the independent absence observation. Permission failures, included or unreadable sources, and other errors still fail the runtime gate. These classifications establish neither successful notification nor log delivery; the setting, blob, cursor and Datadog receipt gates still apply.

The candidate verification records a schedule window after the controlled task barriers and before restoring periodic execution. After late-source delivery, it pauses writers and checks every task's unchanged managed identity and artifact, recent successful execution templates for CAJ or installed candidate bytes for FA, and runtime telemetry from that window. Any failed recent execution or unclassified runtime error fails this observation. Filter-controlled runs occur afterward, so they cannot supply the scheduled-execution evidence. Receipts contain selected metadata and event IDs without environment values. This collector has local regression coverage; native qualification remains pending.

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

Poll until every execution is terminal. Check again after the schedule change to establish a stable boundary. Stop the updater before changing artifacts. The harness requires Manual readback and two stable observations across the full writer set before staging. A successful PATCH or an empty single observation does not establish quiescence.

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
5. Use the separately built and QA-tested recovery artifact. It restores pre-feature global rejection in `resource_client.py` and retains both lowercase consumer fixes. Keep schedules paused. Run reverted discovery to completion and verify global IDs are absent from the resource cache. Then run scaling to completion and verify assignment pruning. Resume diagnostics only after both barriers pass. Diagnostics otherwise defaults missing resource entries to included and can recreate exports from stale assignments.
6. Verify the regional control route and absence of dangling feature-added settings before allowing destination deletion, and again after resumption. Restore schedules and the updater only when their selected artifacts retain safe consumers. Preserve current cursor progress and reconcile any restored cache against current assignments.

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

Require authoritative absence of every recorded group, staging account, assignment, custom role, deployment, and pending create. The harness independently scans RBAC and derives supported parent/nested source types from the product constants for its exact-name setting scan. It retains unmatched owned objects and fails an incomplete scan. Installer group cleanup also requires the current group's latest successful write to match a recorded deployment correlation. Repeating cleanup after verified disposal never mutates recreated groups. These installer and nested-scan paths still require live acceptance. Preserve an unrelated sentinel resource, setting, and grant across repeated cleanup. A successful lab disposal does not turn a failed recovery rehearsal into a passing one.

When group deletion has already removed nested deployment records, a retry can reuse the prior complete reconciliation only with recorded group-deletion intent, authoritative absence of every owned group, and matching terminal correlations for surviving deployments. New deployment submissions invalidate that history. The independent RBAC and source-setting scans still run before deployment metadata is removed.
