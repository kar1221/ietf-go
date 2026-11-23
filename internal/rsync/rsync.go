package rsync

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/exec"
)

const endPoint = "rsync.ietf.org::mailman-archive/"

func workingGroupExistsOnRemote(ctx context.Context, workingGroup string) bool {
	cmd := exec.CommandContext(ctx, "rsync",
		"--list-only",
		"--",
		endPoint+workingGroup,
	)

	err := cmd.Run()
	if err == nil {
		return true
	}

	return false
}

func FetchWorkingGroup(ctx context.Context, path, workingGroup string) error {
	exists := workingGroupExistsOnRemote(ctx, workingGroup)
	if !exists {
		return fmt.Errorf("rsync: file %q doesn't exist", workingGroup)
	}

	cmd := exec.CommandContext(ctx, "rsync",
		"-rltpvz0",
		"--partial",
		"--safe-links",
		endPoint+workingGroup,
		path,
	)

	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr

	if err := cmd.Run(); err != nil {
		return fmt.Errorf("rsync: error syncing %q: %w", workingGroup, err)
	}

	log.Printf("rsync: sync %q successfully", workingGroup)
	return nil
}
