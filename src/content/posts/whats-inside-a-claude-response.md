---
title: "What's Inside a Claude Response? I Logged the Stream to Find Out"
description: "A streamed Claude reply is a short sequence of events. The model keeps no conversation state between calls, empty thinking blocks are still billed, and a tight max_tokens budget covers thinking and the visible answer together."
pubDatetime: 2026-12-26T09:00:00+05:30
tags:
  - field-notes
  - claude
  - anthropic
  - streaming
  - agentic-ai
  - llm
  - poc
featured: false
draft: false
---

*Field Notes — practical lessons from things I've built, broken, or been asked about.*

I use Claude the way most applications do: send a prompt, watch the answer stream in, send the next message. I knew how to call the API. I wanted to know what was actually arriving.

So I built a small terminal agent, logged **every raw event** the SDK received, and ran the same pitch conversation twice. What I found is simpler than the docs make it sound, and a few defaults are easy to miss.

- A streamed reply is a short, predictable sequence of events. The answer arrives a few characters at a time inside `content_block_delta`.
- **The model keeps no conversation state between calls.** Every request resends the whole history, so the input token count rises every turn.
- `stop_reason: "end_turn"` means the model finished this reply. The server stores nothing from it.
- On newer Claude models the thinking block arrives **empty by default** (`display: "omitted"`). The thinking still happens, and it is **still billed as output tokens**.
- In my v1 run, one reply was **cut off mid-sentence**. Hidden thinking used most of the 1,024-token `max_tokens` budget, so only about 118 words of answer fit.
- Setting `thinking={"type": "adaptive", "display": "summarized"}` returns a readable summary of the reasoning. The summary itself is billed the same as leaving the text omitted.

## The setup

The test subject is a **Startup Pitch Review Agent**: a terminal app where the model plays an early-stage investor. You pitch a startup, it asks one question at a time across 7 areas (Problem, Solution, Market, Traction, Business Model, Competition, Team & Ask), scores each answer out of 10, and finally writes a Pitch Readiness Report.

For the test pitch I used a made-up startup called **FlakeGuard**: *"automatically detects, quarantines and explains flaky tests in CI pipelines"*, raising a $1.5M Seed round.

I built two versions of the agent that differ only in the thinking setting:

| | v1 | v2 |
| --- | --- | --- |
| `thinking` parameter | omitted, so the model default applies | `{"type": "adaptive", "display": "summarized"}` |
| What the terminal shows | the answer only | a grey **Thinking:** summary, then the answer |
| Log file | `logs/pitch_review_stream.log` | `logs/pitch_review_stream_v2.log` |

Both used the same model (Claude Opus 5.5, through an API gateway), the same prompts, and `max_tokens=1024` per turn.

**How I collected the evidence.** Instead of reading only the convenient `text_stream`, the agent walks through *every* raw event the SDK receives and writes each one to a log file as JSON. It also logs the request, the final assembled message, and token usage. You can watch the log live from a second terminal while the conversation runs:

```powershell
Get-Content logs\pitch_review_stream.log -Wait -Tail 50   # PowerShell
tail -f logs/pitch_review_stream.log                      # bash
```

Run the agent normally in one terminal and follow the log in another.

## Knowledge block 1: A streamed reply is a short event sequence

**Seen in the POC:** every response in the logs followed the same structure.

```
message_start          -> message id, model, starting usage (input tokens)
content_block_start    -> index 0: a "thinking" block
content_block_delta    -> thinking_delta / signature_delta
content_block_stop     -> thinking block done
content_block_start    -> index 1: a "text" block
content_block_delta    -> text_delta, text_delta, text_delta ... (the answer, in small pieces)
content_block_stop
message_delta          -> stop_reason + final output token count
message_stop
```

![One streamed Claude reply. A thinking block arrives first, then the answer streams as text_delta events, and stop_reason plus the final output token count arrive at the end.](/posts/whats-inside-a-claude-response/stream-events.png)

Real lines from the v1 log (first turn of the FlakeGuard pitch):

```
EVENT {"message":{"id":"msg_...","content":[],"role":"assistant","type":"message",
       "usage":{"input_tokens":708,"output_tokens":6, ...}},"type":"message_start"}
EVENT {"delta":{"signature":"CAQShgUKEggkEAEYAjgBQgh0aGlua2luZxIMao97...","type":"signature_delta"},"index":0,"type":"content_block_delta"}
EVENT {"index":0,"type":"content_block_stop","content_block":{"signature":"CAQShgUK...","thinking":"","type":"thinking"}}
EVENT {"delta":{"text":"**","type":"text_delta"},"index":1,"type":"content_block_delta"}
EVENT {"delta":{"text":"First impressions:** Fl","type":"text_delta"},"index":1,"type":"content_block_delta"}
...
EVENT {"delta":{"stop_reason":"end_turn"},"type":"message_delta","usage":{"input_tokens":708,"output_tokens":299, ...}}
```

Things to notice:

- **The answer arrives in small pieces.** `"**"`, then `"First impressions:** Fl"`. The pieces follow the tokenizer, so they cut across word boundaries.
- **The final `output_tokens` arrives in `message_delta`**, at the very end. `message_start` only shows a placeholder count.
- **There is a thinking block at index 0 before the text**, even though v1 never asked for thinking. More on that in knowledge block 3.

The logger in the agent skips empty thinking deltas and trims signatures to 40 characters, which is why the v1 log looks quieter than the raw stream. The assembled message still shows `"thinking": ""`.

> **Tip:** the Python SDK also emits convenience events such as `text`, built from the raw deltas. If you log everything, filter to the raw event types or you will see every piece of text twice.

> **Architect's rule:** log the raw stream at least once while you are building. Ten minutes of event JSON taught me more than the docs alone did.

## Knowledge block 2: The model keeps no conversation state

**Seen in the POC:** this was my first real puzzle. In a pitch conversation you constantly refer back to earlier messages. In the v1 run, I answered a pricing question with:

> *"700 euros per year from one DevOps team, 3 annual contracts we have got so far, 5 DevOps team from one company, 15 DevOps teams from second company and 8 DevOps teams from 3rd Company"*

The investor's reply referred straight back to numbers from several turns earlier:

> *"Three companies running FlakeGuard across 5, 15 and 8 DevOps teams is the beginning of a land-and-expand story… **But the numbers don't reconcile.** If a team pays ~€700/year…"*

To say "the numbers don't reconcile", the model had to compare this answer with the ~$5,000 average contract and the $18,000 MRR I had given earlier. How did it still have those numbers?

**What's happening:** the Messages API is **stateless**. Nothing about the conversation is stored on the server between calls. The application keeps a `messages` list and **sends the whole list again on every request**:

```
system:    "You are an experienced early-stage investor..."
user:      "Startup name: FlakeGuard ... Stage: Seed ... Raising: $1.5M"
assistant: "First impressions ... **[Area 1/7 - Problem]** Walk me through..."
user:      "Flaky tests block merges ... a 40-engineer team loses ~6 engineer-hours/week"
assistant: "... **Score: 6/10** ... **[Area 1/7 - Problem]** ..."
  ... every earlier turn ...
user:      "700 euros per year from one DevOps team ..."      <- the newest message
```

![Each turn resends the whole messages list. The newest founder answer is only a few dozen tokens, and the input token count grows because the earlier history is sent again.](/posts/whats-inside-a-claude-response/history-resent.png)

### Worked example: which "data" did I mean?

The clearest case came in the v2 run. After two rounds of the investor asking for real numbers, I answered with just five words. This is all the log shows for that request:

```
REQUEST [Investor] model=claude-opus-5-5 max_tokens=1024 messages=7
REQUEST last user message: {"role": "user", "content": "I dont have the data"}
```

"I dont have the data" means nothing on its own. *Which* data? Yet the investor's reply was precise:

> *"I appreciate the honesty; it's better than making up a number. But it's a real gap. Your product sits in the CI pipeline and classifies failures for a living, so **before-and-after data on reruns, compute minutes and dismissed real failures** should be the easiest data you have."*

The key is the first log line. My logger only prints the *last* message (`messages[-1]`), and `messages=7` shows the request contained **seven** messages: every earlier question and answer, plus this one.

The code that builds the request is the agent's `turn()` method:

```python
def turn(self, founder_text: str) -> str:
    self.messages.append({"role": "user", "content": founder_text})      # add the founder's answer
    reply = self._call(self.messages, MAX_TOKENS_TURN)                    # send the WHOLE list
    if reply:
        self.messages.append({"role": "assistant", "content": reply})    # save the investor's reply
```

So the request for that turn looked roughly like this:

```
system:    "You are an experienced early-stage investor reviewing a startup pitch..."
user:      "Startup name: FlakeGuard ... Stage: Seed ... Raising: $1.5M ..."
assistant: "First impressions ... **[Area 1/7 - Problem]** how much do flaky tests cost them..."
user:      "It's a productivity tax that compounds. In 30 interviews ..."
assistant: "... **Score: 7/10** ... What does your own product data show about the actual
            cost of flakiness? ... how many reruns and compute minutes ..."
user:      "20 percent false postives, 80 percent are real"
assistant: "... **Score: 4/10** ... From your product data, how many CI failures do they have
            per month, how many of those turned out to be flaky, and roughly how many reruns
            or compute minutes did that cost them ..."       <- "the data" was asked for here
user:      "I dont have the data"                              <- the only line the log printed
```

The model reads the full list on every call. It sees its own earlier question about CI failures, reruns and compute minutes, and works out what "the data" means. The meaning comes entirely from the history the app sent again.

### Proof from the logs

Each `REQUEST` line logs how many messages were sent. The count goes 1, 3, 5, 7, and so on: each new user message plus every earlier exchange. Input tokens rise in step:

| v1 turn | Messages sent | Input tokens |
| --- | --- | --- |
| 1 | 1 | 708 |
| 2 | 3 | 1,072 |
| 3 | 5 | 1,440 |
| 4 | 7 | 1,773 |
| 5 | 9 | 2,331 |
| 6 | 11 | 2,616 |
| 7 | 13 | 3,020 |
| 8 | 15 | 3,317 |

The newest message was only a few dozen tokens each time, and the input count grew with every turn. **That growth is the history being resent.**

The v2 run shows the same thing from the model's side. In turn 3 the investor flagged that my *"20 percent false positives"* answer was ambiguous. In turn 4, the thinking summary says:

> *"That question also connects to the **20% ambiguity I flagged earlier**."*

It could only connect to something "flagged earlier" because that earlier turn was included in the request.

### What `end_turn` means

`stop_reason` explains why the model stopped producing output:

| `stop_reason` | Meaning |
| --- | --- |
| `end_turn` | The model finished its reply naturally |
| `max_tokens` | It hit the `max_tokens` limit and the reply was cut off |
| `stop_sequence` | It hit a custom stop sequence |
| `tool_use` | It wants to call a tool |
| `pause_turn` | It paused a long-running turn that can be resumed |
| `refusal` | It declined for safety reasons |

`end_turn` records that this reply finished. The next turn still knew what "the data" meant, because the app had kept that reply in `self.messages` and sent it again. Clear the list and the next call starts from a blank conversation.

**Practical consequences:**

- Long conversations get more expensive with every turn, because you pay again for the entire history.
- The app has full control over what the model can see: you can trim, summarize or edit the history before sending.

> **Architect's rule:** treat `self.messages` as the conversation's memory. The server holds none of it.

## Knowledge block 3: An empty thinking block still means thinking happened

**Seen in the POC:** I remembered seeing the model's chain of thought in other tools, such as Claude 4.5 in Cursor and the Claude app. In the v1 run, every assembled thinking block looked like this:

```
"thinking": ""
```

All 8 v1 turns had a thinking block with **0 characters** of thinking text.

**What's happening:** on newer Claude models (Opus 4.7 and later, Sonnet 5 and later, and the Claude 5 family generally) the default is `display: "omitted"`. The model **does think**, and the API returns the thinking block **without its text**. Opus 4.6 and Sonnet 4.6 used `"summarized"` as the default, which is why I used to see reasoning.

The block still carries a **`signature`**:

```
{"delta":{"signature":"CAQShgUKEggkEAEYAjgBQgh0aGlua2luZxIMao97...","type":"signature_delta"}}
```

The signature is an **encrypted copy of the reasoning**. If you send the thinking block back in a later request (for example during tool use), the API uses it to restore the model's reasoning state. The empty block also tells you that thinking happened at all.

### How to see a summary

Ask for a summary in the `messages.stream(...)` call:

```python
thinking={"type": "adaptive", "display": "summarized"},
```

This returns a readable **summary** of the reasoning. Current models return a summary rather than the raw, word-for-word chain of thought. Knowledge block 5 shows what this looked like in v2. In that run the summary streamed in small pieces like the answer does, after a pause of a few seconds while the model began thinking.

### Thinking stays out of this agent's history

The pitch agent saves **only the visible reply text** in `self.messages`, so thinking blocks never go back. That works here, because the agent uses no tools. The model still gets the full conversation and thinks again on each turn. It just cannot see *how* it reasoned on earlier turns.

That is why, in the "I dont have the data" example, the investor understood the question from its **visible** earlier question. Even in v2, when the turn-4 summary says *"the 20% ambiguity I flagged earlier"*, that refers to something it wrote in a visible reply. For agents that use tools, pass the full content blocks back, thinking and signature included.

> **Architect's rule:** an empty thinking block means `display: "omitted"`. Check the signature, and check `usage.output_tokens`, before you conclude that the model skipped thinking.

## Knowledge block 4: Hidden thinking is still billed, and it counts toward `max_tokens`

**Seen in the POC:** if the thinking is hidden, is it still billed?

**Yes.** `display` controls only what is *returned*. The thinking happens, and is billed as output tokens, under every setting.

### Proof: billed output versus visible output (v1)

The table compares billed `output_tokens` with the visible answer in v1. Visible tokens are a **rough estimate** (word count × ~1.33). The point is the size of the gap, not the exact numbers.

| v1 turn | Visible answer (words) | ≈ Visible tokens | Billed `output_tokens` | ≈ Hidden (thinking) |
| --- | --- | --- | --- | --- |
| 1 | 141 | ~190 | 299 | ~110 |
| 2 | 139 | ~185 | 427 | ~240 |
| 3 | 127 | ~170 | 529 | ~360 |
| 4 | 163 | ~215 | 694 | ~480 |
| 5 | 133 | ~175 | 352 | ~175 |
| 6 | 147 | ~195 | 886 | ~690 |
| 7 | 115 | ~155 | 439 | ~285 |
| 8 | 118 | ~155 | **1,024** | **~870** |

The visible replies stay a similar length every turn (115–163 words), and billed output ranges from 299 to 1,024. **The difference is thinking you pay for and cannot see in the terminal.**

### Turn 8: thinking used up the answer's budget

Turn 8 is the most useful finding of the POC:

```
USAGE input=3317 output=1024 stop_reason=max_tokens
```

The reply ended mid-sentence:

> *"...I'll hold the reconciliation for traction. **Score: 5/10** (real signal, but incon"*

**`max_tokens` covers thinking *and* text together.** On a harder turn, where I gave messy, inconsistent numbers, the model thought for longer. Thinking took roughly 870 of the 1,024 tokens, and the answer was cut off. With `display: "omitted"` the terminal shows a short reply. The clue is `stop_reason: "max_tokens"`.

![On v1 turn 8, max_tokens was 1,024. Hidden thinking used about 870 of those tokens, so the visible answer was cut off mid-sentence.](/posts/whats-inside-a-claude-response/max-tokens-budget.png)

> **Architect's rule:** if you set a tight `max_tokens` on a model that thinks, budget for the thinking too, and always check `stop_reason` before trusting the reply.

### What am I actually paying for?

Once I saw the empty thinking blocks next to the billed token counts, my reaction was blunt:

> *So an empty thinking block means `display: "omitted"` by default, which means we're still charged for the output tokens but can't see them. As a consumer, that feels unethical: you're charging me for something, taking it out of my output tokens, and not showing it to me.*

I put this to Claude, the model I was working with during the POC. Its first point was that, being made by Anthropic, it is a poor judge of its own billing. Then it set out how the billing works so I could decide for myself. Here is what I learned.

**What the bill covers**

- **You pay for thinking whether you see it or not.** `display` controls only what comes back to you. The thinking runs and is billed the same under `"omitted"` and `"summarized"`.
- **Turning the summary on keeps the bill the same.** You are billed for the full thinking. Moving from v1 to v2 showed me more of what I was already paying for.
- **The raw chain of thought stays off the wire on current models.** Even with `"summarized"` you get a condensed version. See the summary-length table in knowledge block 5.
- **Billed output will be larger than the visible reply.** `usage.output_tokens` (the `USAGE ... output=` log line) includes all the thinking, which is why the v1 table above shows gaps of 110 to 870 tokens per turn.

**Why `"omitted"` is the default**

- **Speed.** With the thinking text left out, the answer starts streaming sooner.
- **Protection against copying.** The raw reasoning is withheld partly so others cannot copy the model's reasoning to train their own models.
- **The thinking is real compute.** It is what makes the answer better. In the pitch agent, it is how the investor caught the €700-per-team price clashing with the earlier ~$5,000 average contract, and how it noticed my "20 percent" answer could mean two different things.

**What is fair to criticise**

- **The default changed quietly.** On Opus/Sonnet 4.6 the default was `"summarized"`. A developer who moves to a newer model and skips the docs pays for thinking they never see, and may not realise it exists. That is exactly what happened to me in v1.
- **Hidden thinking is hard to audit.** You can see its cost in `usage.output_tokens`, and, as turn 8 showed, its side effects, such as a reply cut off at `max_tokens`.

My reaction was a sensible response to that, even though the billing itself is consistent.

**What you can control**

You can see and limit what thinking costs:

1. **Watch the cost.** Log `usage.output_tokens` and compare it with the length of the visible reply. The difference is roughly what thinking cost you, as in the v1 table above.
2. **Lower the effort level.** This is the main way to spend less on thinking:
   ```python
   output_config={"effort": "low"},   # low | medium | high | xhigh | max
   ```
   It is worth testing on the pitch agent: run the same FlakeGuard pitch at `low` and `medium`, then compare token usage *and* whether the investor still catches contradictions and scores fairly. The reasoning is the product here, so cheaper is a trade-off to measure.
3. **Keep `display: "summarized"`** so you can see roughly what you are paying for.
4. **On the newest models, leave thinking on.** On Opus 5.5/5.6 and Sonnet 5.6, `{"type": "disabled"}` returns a 400 error. Lowering effort is the main control there.

## Knowledge block 5: `display: "summarized"` shows a condensed version of the thinking

v2 adds a single parameter:

```python
thinking={"type": "adaptive", "display": "summarized"}
```

### Proof: the thinking blocks now contain text

| | v1 log | v2 log |
| --- | --- | --- |
| `thinking_delta` events with text | 0 | 186 |
| Thinking text per turn | 0 characters, every turn | 383–835 characters |
| `signature_delta` events | 8 (one per turn) | 4 (one per turn) |

Raw v2 events (the summary streams in small pieces, like the answer):

```
EVENT {"delta":{"thinking":"I'm get","type":"thinking_delta"},"index":0,"type":"content_block_delta"}
EVENT {"delta":{"thinking":"ting my","type":"thinking_delta"},"index":0,"type":"content_block_delta"}
EVENT {"delta":{"thinking":" first impressions of the business","type":"thinking_delta"},"index":0,"type":"content_block_delta"}
```

### What the summaries show

The summaries were the most interesting part of the POC, because they show *how* the investor arrives at its score.

**Turn 2.** After my "30 interviews, ~6 engineer-hours/week" answer:

> *"The time savings are self-reported rather than measured from product data… The outage story looks like the stronger driver, so I'd put this around a 7 out of 10 and look for a sharper follow-up within the problem area."*

**Turn 3.** After my one-line answer, *"20 percent false positives, 80 percent are real"*:

> *"The founder's answer is terse and could mean two things: that 20% of failures are flaky, or that FlakeGuard's detection has a 20% false-positive rate. That ambiguity matters, so I'll rate the answer around 4/10…"*

**Turn 4.** After *"I don't have the data"*:

> *"The irony is that the product runs on CI data, so instrumenting before and after metrics for case studies would be essential…"*

You can see the score decided *before* the visible answer is written, and the follow-up question chosen on purpose. For a pitch-coaching tool, that reasoning is useful to show the founder.

### The summary is shorter than the thinking you pay for

| v2 turn | Billed `output_tokens` | ≈ Visible answer tokens | ≈ Thinking tokens (billed) | Summary length (chars / ≈ tokens) |
| --- | --- | --- | --- | --- |
| 1 | 524 | ~205 | ~320 | 536 / ~135 |
| 2 | 527 | ~180 | ~345 | 835 / ~210 |
| 3 | 368 | ~155 | ~215 | 383 / ~95 |
| 4 | 463 | ~160 | ~300 | 618 / ~155 |

All estimates are rough, and the pattern holds: **the summary is a condensed version of the thinking.** You are billed for the full thinking, and you see a shorter summary of it.

Other observations:

- In this run the summary streamed in small pieces, after a pause of a few seconds while the model started thinking.
- The thinking summary was only printed and logged. It stayed out of the conversation history; the history holds the visible replies.

> **Caveat:** v1 and v2 were separate conversations with different answers, so this is a comparison of patterns. Treat the token counts as observations from those two runs.

## What else the `thinking` object takes

After v2 worked, the next question was: *what else can go inside `thinking={"type": "adaptive", "display": "summarized"}`?*

Two fields matter. **`type`** controls *whether and how* the model thinks, and **`display`** controls *what it shows you*. A third, separate parameter, **`effort`**, controls *how much* it thinks. Which values work depends on the model, so check them against the model you actually run (for this POC, Claude Opus 5.5).

### `thinking.type`: whether and how the model thinks

| Value | What it does | Where it works |
| --- | --- | --- |
| `"adaptive"` | The model decides when and how much to think (recommended) | All current models. On the newest models, leaving out `thinking` does the same thing |
| `"enabled"` + `budget_tokens: N` | Older style: think up to N tokens | Older models (Claude 4.5 and earlier, e.g. Haiku 4.5). Deprecated on Opus/Sonnet 4.6. **Returns a 400 error on 4.7+ and all Claude 5 models** |
| `"disabled"` | Turns thinking off | Opus 4.7/4.8 and Sonnet 5. On Opus 5 and Haiku 5.5, only at effort `high` or lower. **Returns a 400 error on Opus 5.5/5.6 and Sonnet 5.5/5.6** |
| `"between_tools"` | Turns off up-front thinking on Sonnet 5.5 | Sonnet 5.5 only, at effort `high` or lower |

### `thinking.display`: what you see

`display` changes only what is returned. The thinking happens and is billed the same under every value.

| Value | What you get | Notes |
| --- | --- | --- |
| `"omitted"` | Thinking block with empty text, plus the signature | **Default** on Opus 4.7+, Sonnet 5+ and the Claude 5 family (my v1) |
| `"summarized"` | A readable summary of the reasoning | Was the default on Opus/Sonnet 4.6 (my v2). Current models return a summary |
| `"updates"` | Hidden like `"omitted"`, and returns short progress notes between tool calls, e.g. *"Searching the docs now…"* | Beta: needs the header `thinking-display-updates-2026-08-18`. Useful when the model uses tools. The pitch agent has none, so it would gain nothing here |

A newer beta, `"titles"`, returns short status lines while the model thinks. It needs the header `thinking-display-titles-2026-12-01`. I did not use it in this POC.

### `output_config.effort`: the control that actually changes cost

How much the model thinks is set by `effort`, a separate parameter from `thinking`:

```python
thinking={"type": "adaptive", "display": "summarized"},
output_config={"effort": "medium"},   # low | medium | high | xhigh | max
```

| Effort | Use it for |
| --- | --- |
| `low` | Simple turns, sub-agents, high-volume or speed-sensitive work |
| `medium` | **Default** on Opus 5.5/5.6, Sonnet 5.6 and Haiku 5.5; a reasonable middle ground |
| `high` | Default on most other models; good for work where quality matters most |
| `xhigh` | Coding and long agent tasks on the models that support it |
| `max` | When correctness matters more than cost |

Lower effort means less thinking, fewer output tokens and lower cost. Effort is the main cost control. `display` changes what you see.

### What I'd use for the pitch agent

Keep `thinking={"type": "adaptive", "display": "summarized"}`, as in v2. It costs the same as the omitted default and shows the founder *why* they got each score. To spend less, lower `effort`, and check that the investor's questions stay sharp at the lower level.

## What I took away

1. **Log the raw stream at least once.** The event sequence is short, and seeing it made the rest of the API click.
2. **The API is stateless.** "Memory" is your `messages` list being sent again, and you pay for it again every turn.
3. **`end_turn` is a stop reason.** Always check `stop_reason`. `max_tokens` means the reply was cut off.
4. **Empty thinking blocks mean `display: "omitted"`.** The thinking still ran, and it is still billed.
5. **`max_tokens` includes thinking.** A tight limit can cut off the visible answer on hard turns, as happened in v1 turn 8.
6. **Use `display: "summarized"`** when the reasoning is useful to show. In a pitch-review tool, showing the investor's reasoning is a feature.
7. **Use `effort` to control cost.** `display` changes what comes back.

## Appendix: per-turn usage from the logs

**v1 (`display` omitted by default), 8 investor turns**

| Turn | Messages | Input | Output | Stop reason |
| --- | --- | --- | --- | --- |
| 1 | 1 | 708 | 299 | end_turn |
| 2 | 3 | 1,072 | 427 | end_turn |
| 3 | 5 | 1,440 | 529 | end_turn |
| 4 | 7 | 1,773 | 694 | end_turn |
| 5 | 9 | 2,331 | 352 | end_turn |
| 6 | 11 | 2,616 | 886 | end_turn |
| 7 | 13 | 3,020 | 439 | end_turn |
| 8 | 15 | 3,317 | 1,024 | **max_tokens** |

**v2 (`display: "summarized"`), 4 investor turns**

| Turn | Messages | Input | Output | Thinking summary (chars) | Stop reason |
| --- | --- | --- | --- | --- | --- |
| 1 | 1 | 907 | 524 | 536 | end_turn |
| 2 | 3 | 1,365 | 527 | 835 | end_turn |
| 3 | 5 | 1,651 | 368 | 383 | end_turn |
| 4 | 7 | 1,880 | 463 | 618 | end_turn |

*Sources: [Thinking](https://platform.claude.com/docs/en/build-with-claude/thinking), [Thinking configuration](https://platform.claude.com/docs/en/build-with-claude/thinking/reference/configuration), [Effort](https://platform.claude.com/docs/en/build-with-claude/effort), [Streaming messages](https://platform.claude.com/docs/en/api/messages-streaming), and [Stop reasons](https://platform.claude.com/docs/en/build-with-claude/handling-stop-reasons) (Anthropic); measurements from the Startup Pitch Review Agent POC.*
