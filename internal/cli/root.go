package cli

import "github.com/spf13/cobra"

func NewRootCmd() *cobra.Command {
	root := &cobra.Command{
		Use:   "dclone",
		Short: "S3 -> S3 copy tool: migrates objects between S3-compatible storage providers",
		// Silence cobra's own error printing; we print it in main.
		SilenceErrors: true,
		SilenceUsage:  true,
	}
	root.AddCommand(newBackupCmd())
	return root
}
