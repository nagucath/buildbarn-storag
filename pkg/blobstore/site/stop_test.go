package site

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"syscall"
	"testing"
	"time"

	"github.com/buildbarn/bb-storage/pkg/program"
)

func TestServiceStop(t *testing.T) {
	if path := os.Getenv("BB_TEST_STOP_CHILD"); path != "" {
		program.RunService(func(ctx context.Context, _ program.Group, deps program.Group) error {
			deps.Go(func(ctx context.Context, _, _ program.Group) error {
				<-ctx.Done()
				fmt.Println("closed")
				if path == "fail" {
					return errors.New("injected close error")
				}
				return nil
			})
			fmt.Println("ready")
			<-ctx.Done()
			return nil
		})
		return
	}
	for _, mode := range []string{"success", "fail"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestServiceStop$")
			cmd.Env = append(os.Environ(), "BB_TEST_STOP_CHILD="+mode)
			out, err := cmd.StdoutPipe()
			if err != nil {
				t.Fatal(err)
			}
			if err = cmd.Start(); err != nil {
				t.Fatal(err)
			}
			defer func() {
				if cmd.ProcessState == nil {
					cmd.Process.Kill()
					cmd.Wait()
				}
			}()
			scanner := bufio.NewScanner(out)
			if !scanner.Scan() || scanner.Text() != "ready" {
				t.Fatal("failed to start")
			}
			if err = cmd.Process.Signal(syscall.SIGTERM); err != nil {
				t.Fatal(err)
			}
			if !scanner.Scan() || scanner.Text() != "closed" {
				t.Fatal("dependency did not stop")
			}
			err = cmd.Wait()
			if mode == "success" && err != nil {
				t.Fatal(err)
			}
			if mode == "fail" && cmd.ProcessState.ExitCode() != 1 {
				t.Fatal("lost close failure", err)
			}
		})
	}
}
