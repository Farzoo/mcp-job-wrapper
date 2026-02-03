# MCP Job Wrapper

Zero friction async wrapper for any MCP server.

## Usage

```bash
python wrapper.py <command> [args...]
```

## Example

```bash
python wrapper.py codex mcp-server
python wrapper.py uvx some-mcp-server --option value
```

## The wrapper

- Launches the upstream MCP server
- Exposes the same tools (same name, description, schema)
- Each tool returns a `job_id` immediately instead of blocking
- Adds `job_status`, `job_result`, `job_cancel`, `job_list` tools

## Environment variables

- `MCP_WRAPPER_RESULT_TIMEOUT`: Seconds to wait in `job_result` (default: 220)
- `MCP_WRAPPER_MAX_JOBS`: Max jobs to keep in memory (default: 100)
- `MCP_WRAPPER_POOL_SIZE`: Max upstream processes for parallelism (default: 1)
- `MCP_WRAPPER_PARALLEL_UPSTREAM`: Allow parallel requests on a single upstream (default: 0)