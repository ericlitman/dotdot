# Connect ChatGPT to Echo Dots

Enable the bridge's MCP endpoint in `config.local.toml` and restart the bridge.

```toml
[bridge]
enable_mcp = true
```

Set `allow_server_initiated_calls = true` on each satellite you want ChatGPT to call. Apply the satellite configuration with `dotdot deploy`.

The bridge serves stateless JSON-RPC over Streamable HTTP at `POST /mcp`. It uses the same Bearer token as the bridge API. With the default configuration, `/mcp` returns HTTP 404.

```sh
curl -H "Authorization: Bearer $DOTDOT_TOKEN" -H 'Content-Type: application/json' \
  -d '{"jsonrpc":"2.0","id":1,"method":"tools/list"}' http://127.0.0.1:8765/mcp
```

| Tool | Effect |
| --- | --- |
| `list_echo_dots` | Lists connected devices, their IDs, mute and call state, and whether each accepts calls. |
| `call_echo_dot(device_id, message?)` | Calls one satellite using the bridge's default backend. The satellite chimes before opening its microphone. The optional message supplies the opening prompt on supported backends. |

A refused call returns `isError: true` and the same error code as `POST /api/calls`, including `device_offline`, `device_muted`, `device_opted_out`, and `bridge_busy`.

## ChatGPT connector

1. If your workspace supports a private MCP tunnel, connect the tunnel to the bridge's `/mcp` endpoint. Configure the authenticated tunnel route to send the bridge Bearer token upstream. This setup keeps the bridge private.
2. Alternatively, use an HTTPS proxy with OAuth. Route only `/mcp`, authenticate the caller, then add the bridge Bearer token on the upstream request.
3. In ChatGPT's connector settings, add the MCP connector using your tunnel or proxy and authorize access. To allow unattended calls, add a Custom Rule for `call_echo_dot` and select **Take action without asking** if available.
4. In the Dot's instructions, specify how to choose a room. For example, “When I ask you to call the kitchen, use `list_echo_dots` to find `echo-kitchen`, then use `call_echo_dot` with that ID and the message I gave you.”
