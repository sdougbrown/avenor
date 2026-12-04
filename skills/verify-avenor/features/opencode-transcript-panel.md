# OpenCode terminal transcript panel

Build Avenor and the OpenCode package with `mise run go-build` and
`mise run js-opencode-build`. Follow the [OpenCode scratch setup](opencode-conversations.md#setup)
and launch `opencode --standalone` in the scratch project, with the local
plugin directory enabled.

Ask OpenCode to call `avenor_spawn` with `backend: pi`, `wait: false`, a
distinctive label, and the prompt `Reply with the single word OK and nothing
else.` Enter `/avenor`. With one run, verify that the transcript opens without
a picker. Capture the panel during the run and after it shows `OK` and a
terminal status. Close and reopen the panel to verify the completed transcript
is still available. Open `/avenor` from a new conversation and verify that
the previous run is not listed.

For the picker, spawn another run with a different label. Open the panel, press
`r`, and select each label in turn. Verify that the displayed transcript belongs
to the selected run. Use `f` to verify the panel switches presentation where
there is room and `Esc` to verify it closes.

Keep terminal captures, launch arguments, and the child's sentinel, event log,
and final status in the evidence directory. Shut down the scratch supervisor
and close the scratch OpenCode instance after capture.
