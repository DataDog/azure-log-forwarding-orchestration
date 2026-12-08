# Agent guidance

Read the guidance for your task and the component you change or review:

- [Personal Azure validation](azure-validation.md) applies to substantial changes across LFO, including the control plane, forwarder, and deployment scripts.
- [Go forwarder parsing guidance](go-forwarder.md) applies only to the Go log forwarder in `forwarder/`.

The forwarder parsing rules and Go test commands do not apply to control plane changes in `control_plane/`. For a change that touches both components, apply the forwarder guidance only to its forwarder changes.
