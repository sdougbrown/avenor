package main

import (
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/sdougbrown/avenor/internal/cli"
	"github.com/sdougbrown/avenor/internal/durablefile"
	"github.com/sdougbrown/avenor/internal/permission"
	clicontract "github.com/sdougbrown/cli-contract"
)

// answerOption mirrors the per-entry shape from the options array in a .req file.
type answerOption struct {
	OptionID string `json:"optionId"`
	Kind     string `json:"kind"`
}

// answerRequest is the subset of a .req file we care about for validation.
type answerRequest struct {
	Options []answerOption `json:"options"`
}

// answerResponse is written to <perm-base>.req.response.
type answerResponse struct {
	Outcome  string `json:"outcome"`
	OptionID string `json:"option_id"`
	Message  string `json:"message"`
}

// answerFlags holds the four answer flags.
type answerFlags struct {
	option  string
	message string
	outcome string
	force   bool
}

// handleAnswer writes the response file for one pending permission request;
// both parse passes' semantics collapse into cobra's native interspersed
// flag parsing (last flag wins; duplicate detection is dropped).
func handleAnswer(ctx context.Context, inv clicontract.Invocation, stderr io.Writer) (any, error) {
	base, err := answerPermBase(inv)
	if err != nil {
		return nil, err
	}
	flags := answerFlagsFromInvocation(inv)
	code := answerWrite(base, flags, stderr)
	if code == 0 {
		return nil, nil
	}
	return exitCode(code), nil
}

// answerPermBase resolves the base the response belongs beside: the path the
// caller named, or the one a run's sentinel derives. A caller holding the
// sentinel needs no knowledge of the derivation; the input contract cannot
// express "exactly one of a flag and a positional", so the pair is checked
// here, before any file is read.
func answerPermBase(inv clicontract.Invocation) (string, error) {
	sentinel := inv.Flags["sentinel-file"]
	nameSupplied := len(inv.Args) > 0
	named := ""
	if nameSupplied {
		named = inv.Args[0]
	}
	switch {
	case sentinel != "" && nameSupplied:
		return "", usageErrorf("avenor answer: --sentinel-file derives the perm base; drop the path")
	case sentinel != "":
		return cli.DerivePermBase(sentinel), nil
	case nameSupplied:
		// An explicitly empty path reaches the read of ".req" and fails there,
		// which is the answer origin gives it.
		return named, nil
	default:
		return "", usageErrorf("avenor answer: --sentinel-file or a perm-base path is required")
	}
}

// answerFlagsFromInvocation builds the answer flags from the declared
// invocation: the single source both the production handler and the test
// wrapper read.
func answerFlagsFromInvocation(inv clicontract.Invocation) answerFlags {
	return answerFlags{
		option:  inv.Flags["option"],
		message: inv.Flags["message"],
		outcome: orDefault(inv.Flags["outcome"], "selected"),
		force:   inv.Bools["force"],
	}
}

// answerWrite validates the answer and writes it, returning the exit code.
func answerWrite(permBase string, flags answerFlags, errOut io.Writer) int {
	if flags.outcome != "selected" && flags.outcome != "cancelled" {
		fmt.Fprintf(errOut, "avenor answer: --outcome must be \"selected\" or \"cancelled\", got %q\n", flags.outcome)
		return 2
	}
	if flags.option == "" {
		fmt.Fprintln(errOut, "avenor answer: --option <id> is required")
		return 2
	}

	err := permission.Respond(permBase, permission.Response{
		OptionID:  flags.option,
		Message:   flags.message,
		Cancelled: flags.outcome == "cancelled",
		Force:     flags.force,
	})
	var notOffered *permission.ErrOptionNotOffered
	switch {
	case err == nil:
		return 0
	case errors.Is(err, permission.ErrRequestMissing), errors.Is(err, permission.ErrRequestMalformed), errors.As(err, &notOffered):
		// A base that names no published request is a usage error: the caller
		// pointed at a run that is not asking.
		fmt.Fprintf(errOut, "avenor answer: %v\n", err)
		return 2
	case errors.Is(err, permission.ErrMessageRequired):
		// The remedy is the text the option asks for, not a write mode: the
		// check runs before anything is written.
		fmt.Fprintf(errOut, "avenor answer: %v; pass --message with the reason it asks for\n", err)
		return 2
	case errors.Is(err, permission.ErrResponseExists):
		fmt.Fprintf(errOut, "avenor answer: %v; pass --force to overwrite\n", err)
		return 2
	}
	var leftover *durablefile.TempNotRemovedError
	if errors.As(err, &leftover) {
		// The response is published; only the staged temp file survived it.
		fmt.Fprintf(errOut, "avenor answer: %v\n", err)
		return 0
	}
	fmt.Fprintf(errOut, "avenor answer: %v\n", err)
	return 1
}
