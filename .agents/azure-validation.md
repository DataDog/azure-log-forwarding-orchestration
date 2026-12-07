# Validate substantial changes in a personal Azure environment

For any substantial change to LFO, recommend a personal Azure validation run alongside local tests. This includes control plane, forwarder, deployment, and operational script changes. Include the deployment path, resources to exercise, expected behavior, and cleanup steps in the recommendation. If the live run is skipped, record why and what remains unverified.

## Choose a deployment path

Use the existing scripts from the repository root:

| Validation target | Script and options | Setup details |
| --- | --- | --- |
| Whole LFO, control plane, or deployment behavior | `python scripts/deploy_personal_env.py --function-apps --force-arm-deploy` or `python scripts/deploy_personal_env.py --container-app-jobs` | Choose the mode affected by the change. Read the [personal environment instructions](../deploy/README.md) and [script](../scripts/deploy_personal_env.py). |
| Go forwarder behavior on a VM | `python scripts/deploy_personal_forwarder_vm.py --base-name "$LFO_VM_BASE_NAME" --subscription-id "$AZURE_SUBSCRIPTION_ID"` | Read the [VM instructions](../scripts/forwarder-vm-deployment/README.md) and [script](../scripts/deploy_personal_forwarder_vm.py). The script provisions a VM and storage, deploys the forwarder, and attempts to set up a Loggy test source. |

Use the whole-LFO path when validation depends on orchestration, scaling, or the container runtime. Choose a Python environment with the Azure SDK dependencies imported by the selected script. Check its build tools, authentication, and required environment variables before deploying. The VM script requires `DD_API_KEY`, `CONTROL_PLANE_ID`, `CONFIG_ID`, and an SSH key. Keep credentials out of recorded evidence.

Confirm that the deployed code comes from the checkout under review. The whole-LFO script builds from `~/dd/azure-log-forwarding-orchestration`, and its Function Apps mode uses Bicep from `~/dd/integrations-management`. Verify those paths and revisions, especially when working in a worktree. Build and deploy the changed code rather than using skip flags that retain an older artifact.

## Discover resources and exercise the change

Choose a personal test subscription and a unique base name for the run. Set `AZURE_SUBSCRIPTION_ID` explicitly. Set `LFO_BASE_NAME` for whole-LFO deployments or `LFO_VM_BASE_NAME` for VM deployments so the scripts do not reuse an existing personal environment by default.

Select and verify the Azure context:

```sh
az account set --subscription "$AZURE_SUBSCRIPTION_ID"
az account show --query '{subscription:id,tenant:tenantId,name:name}' -o json
```

Before deployment, record the existing resources and settings relevant to the scenario. Use script output and Azure CLI discovery to identify the actual resource groups and IDs. Set `TEST_RESOURCE_GROUP` to a verified test group, then inspect it:

```sh
az resource list --subscription "$AZURE_SUBSCRIPTION_ID" --resource-group "$TEST_RESOURCE_GROUP" --query '[].{id:id,type:type,name:name}' -o table
```

Record resources and settings created or modified outside that group, including diagnostic settings and role assignments. Whole-LFO control plane tasks can discover resources and change diagnostic settings across the monitored subscription.

Create or select test source resources that exercise the changed behavior. Use `az` to inspect their diagnostic settings, destination storage, deployed jobs or VM, and execution results. Generate representative logs and verify the expected result in Azure and Datadog. For forwarder changes, verify complete log content and metadata, including the regression input when relevant. For control plane changes, verify the affected discovery, diagnostic settings, deployment, or scaling behavior. A successful deployment alone does not validate the change.

## Clean up and record evidence

After validation, including failed runs, remove only resources created for this run and restore any existing settings the run changed. Stop test workloads and scheduled control plane jobs before removing their resources so they cannot recreate them. Use the recorded IDs to clean up test-created diagnostic settings and role assignments outside the deployment groups. The whole-LFO script can create subscription-level role assignments, which resource-group deletion does not remove.

Inspect each recorded test group before deleting it. For a group created exclusively for this run:

```sh
az group delete --subscription "$AZURE_SUBSCRIPTION_ID" --name "$TEST_RESOURCE_GROUP" --yes
az group exists --subscription "$AZURE_SUBSCRIPTION_ID" --name "$TEST_RESOURCE_GROUP"
```

Confirm that `az group exists` returns `false` and recheck the recorded resources and settings outside the deleted groups. If the run changed the active Azure subscription, restore the previous context. Report the tested revision, scenario, observed results, cleanup status, and any remaining resources in the PR.
