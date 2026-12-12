# Call an Echo Dot from a tagged ChatGPT message

Enable the watcher on the bridge and restart it. The watcher uses the ChatGPT Dot's existing browser session, even when another backend handles calls by default.

```toml
[backends.chatgpt_dot_call]
watch_proactive_messages = true
proactive_tag_prefix = "voice"
```

Set `allow_server_initiated_calls = true` on each satellite the Dot may call.

## Tag format

```text
[voice:office] The laundry is done.
```

Start the assistant message with the tag. The prefix ignores case. Use the exact satellite `device_id`, or use `all` for the first connected, unmuted, opted-in satellite in sorted device ID order. The bridge sends the remaining text to the ChatGPT Dot as the opening prompt. The bridge drops tags observed while busy.

For a scheduled task, add a Custom Instruction such as “When the laundry is done, start your message with `[voice:office]` and follow it with one sentence to speak.”

## Which messages can trigger a call?

The watcher checks for completed assistant messages every two seconds. On startup, reload, navigation, or after losing sight of the last observed turn, it uses the first visible batch of assistant messages as history. An empty page can also mean the chat is still loading. In a genuinely empty chat, the first assistant message establishes history and cannot trigger a call. A subsequent tagged message can.

The first default assistant selector reads `.message-row[data-dot-message="true"] .message-text`. If the page markup changes, update `selectors.assistant_message` and `selectors.assistant_message_streaming` in the ChatGPT Dot configuration.
