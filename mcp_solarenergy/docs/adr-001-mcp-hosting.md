# ADR-001: Operating mode of the MCP server on top of the solar lakehouse

Status: accepted. Date: 2026-12.

## Decision

The server is operated and compared in both modes: locally via stdio (Vibe Code CLI, Claude Code, Cursor) and remotely on Databricks Apps via Streamable HTTP (Vibe Work as a custom MCP connector, external clients). Databricks' managed Genie Agent MCP is presented as a reference but not chosen as the main path.

## Context

The server is to provide agentic read-only access to the Unity Catalog lakehouse and the pipeline's data quality results. Three options are available.

## Evaluation of the options

| Criterion | Local stdio | Databricks Apps | Genie Agent MCP (managed) |
| --- | --- | --- | --- |
| Effort | low configuration | deployment plus app roles | only configuring a Genie agent |
| Authorization | personal token, local secrets | platform OAuth, no token in code | workspace management, UC permissions |
| Control over tools and guardrails | complete, own code | complete, own code | limited; SQL is generated in Genie |
| Reachability for chat clients (custom MCP connector) | no | yes (HTTPS) | yes (agent MCP URL) |
| Portfolio value | good | high: provisioning, OAuth, operation | low: configuring a product |

## Consequences

- The custom build demonstrates tool definition, guardrails and testability; both transports share the same module, so a comparison report can be derived at any time.
- On Apps the personal token is no longer needed; the connection logic then has to be extended to the app context (databricks-sdk, user OAuth), which remains documented as a separate step.
- The Genie Agent MCP remains the reference point for the question of when a managed tool suffices: for purely conversational analysis without custom guardrail requirements.

## Sources

- Databricks: Host an MCP server on Databricks Apps. docs.databricks.com/aws/en/agents/mcp-tools/custom-mcp
- Databricks: Genie Agent MCP server. docs.databricks.com/aws/en/agents/mcp-tools/genie-agent
- Databricks: MCP authentication. docs.databricks.com/aws/en/agents/mcp-tools/authentication-networking
- Mistral: MCP Connectors in Work (Custom MCP Connector). docs.mistral.ai/vibe/work/web/connectors/mcp-connectors
- Mistral: MCP servers in the Vibe Code CLI. docs.mistral.ai/vibe/code/cli/mcp-servers
