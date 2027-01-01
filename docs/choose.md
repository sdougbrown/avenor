# Choose a run type

If you’ll read the review yourself, send one horse. Reach for a workflow when the horse could skip a stage and still tell you it went fine.

<!--@include: ./.vitepress/partials/chooser.md-->

For a workflow, declare the report as required evidence. An enabled [workflow controller](workflow-controller.md) can dispatch ready stages that opt in. You arrange [worker isolation](trust.md) and decide when to start each new review.

Already have reviewers in separate sessions? Use [peer groups](groups.md) to share findings. A [stable](stable.md) can supervise runs of any of these types.

## Try two independent reviews

Suppose you’re changing a command from `print` to `show`. One reviewer checks the instructions and another checks the example. Save this as `team.yaml` in an empty directory:

```yaml
team:
  - name: instructions
    prompt: |
      The command is now show. Check this instruction: "Run show to see the list."
      Reply with the command you found. Use no tools.
  - name: example
    prompt: |
      The command is now show. Check this example: "print --all".
      Reply with the command you found. Use no tools.
post:
  - name: reconcile
    prompt: |
      Which reviewer found the old command, print? Reply with the reviewer's
      name. Use no tools. Here are the replies:
      {{.TeamFinalOutput}}
```

Check the file without starting any agents:

```bash
avenor verify --team-file team.yaml
```

If you used [Pi for your first run](start.md#send-a-read-only-request), run the team with the same backend. Otherwise replace `pi` with your backend. This starts three sessions.

```bash
avenor run --backend pi --team-file team.yaml --on-event team.ndjson
```

Look for `example` in the last session’s `final_output` in `team.ndjson`. [Team](team.md) covers failures and when Avenor skips the follow-up.
