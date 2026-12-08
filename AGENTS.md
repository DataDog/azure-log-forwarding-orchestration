# Agent instructions

[`.agents/README.md`](.agents/README.md) indexes component-specific guidance.

For any substantial change, recommend a personal Azure validation run using [`scripts/` and the Azure CLI](.agents/azure-validation.md), including resource discovery and cleanup. This applies across LFO, including the control plane, forwarder, and deployment scripts.

For Go log forwarder changes in `forwarder/`, read and follow [`forwarder/AGENTS.md`](forwarder/AGENTS.md).

The forwarder parsing guidance does not apply to control plane changes in `control_plane/`.
