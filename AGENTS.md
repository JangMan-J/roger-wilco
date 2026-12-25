For ACPv2 compliance, use the [method criteria](tests/acp-coverage/v2/criteria.md) and [trace checker](tests/acp-coverage/v2/README.md). Count distinct wire names separately from request and notification forms. A host’s feature set does not define the scope.

When documenting ACP evidence, use the [ACP glossary](crates/roger-acp/design/glossary.md) for roles and capability status. Name the host (e.g. Pi-ACP) and donor. Reserve “client” for the ACP protocol role. Distinguish what the host exercised, what Roger translated and what the donor can do.

When changing ACP support, update the affected rows (behavior, file:line, revision and date) in [Pi-ACP’s coverage table](https://github.com/JangKLabs/pi-acp/blob/main/docs/acp-coverage.md) in the same change. Link the companion Pi-ACP commit.
