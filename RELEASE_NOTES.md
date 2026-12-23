# Teamtype v0.1.2_beta · Linux

This fork of Teamtype 0.9.3 keeps the upstream peer protocol. AI-assisted changes add durable edits, crash recovery, lower startup memory use on long histories, and optional retry IDs for scripts. The source includes editor fixes. The existing official VS Code extension remains compatible.

## Upgrade from Teamtype 0.9.3 or the previous wrapper release

1. Choose the `x86_64` or `aarch64` Linux archive for `uname -m`. Verify the download against `SHA256SUMS`.
2. Stop `share` or `join` in the project. Back up the project, including the hidden `.teamtype` directory.
3. Replace the executable at the existing path and check that `teamtype --version` reports `0.1.2_beta`. Start it with the same command in the same directory.

Keep the existing history, key and join address. Members can keep using their existing clients. For servers managed by teamtype-wrapper, upgrade the update checker to the matching Beta to follow this fork. The optional systemd memory budget requires a separate configuration change.

For rollback, stop the new daemon cleanly. If `.teamtype/pending-v1` remains, let this version finish recovery first. Restore the previous executable and restart with the current project files. New retry IDs are local to the accepting daemon. Existing independently generated changes are preserved.
