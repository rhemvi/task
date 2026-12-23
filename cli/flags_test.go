package cli_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/go-task/task/v3/cli"
)

func TestDefaultSorterIsNotCleared(t *testing.T) {
	for _, args := range [][]string{nil, {"--sort=default"}} {
		in, err := cli.Parse(args, cli.Options{})
		require.NoError(t, err)
		e := in.Executor(cli.Options{})
		require.NotNilf(t, e.TaskSorter, "%v left the executor without a sorter", args)
	}
}
