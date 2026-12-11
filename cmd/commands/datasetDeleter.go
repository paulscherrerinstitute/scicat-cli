package cmd

import (
	"crypto/tls"
	"fmt"
	"log"
	"net/http"
	"time"

	"github.com/paulscherrerinstitute/scicat-cli/v3/cmd/cliutils"
	"github.com/paulscherrerinstitute/scicat-cli/v3/datasetUtils"
	"github.com/paulscherrerinstitute/scicat-cli/v3/orchestrator"
	"github.com/spf13/cobra"
)

var datasetDeleterCmd = &cobra.Command{
	Use:   "datasetDeleter [options] datasetPid",
	Short: "Delete a dataset's data by submitting a delete job",
	Long: `Tool to delete the data of a dataset by submitting a SciCat "delete" job.

The dataset itself stays in the data catalog. The archive system deletes the
data and sets the dataset lifecycle (archiveStatusMessage "deleted"); the
dataset can no longer be retrieved afterwards.

--deletionCode is required and must be one of OBSOLETED, EXPIRED or REMOVED.
--deletionMessage is an optional free-text comment.

Only the archiveManager account may use this command. To only reset a
dataset in the archive see datasetCleaner.

Note: this action can not be un-done! Be careful!

For further help see "` + cliutils.MANUAL + `"`,
	Args: exactArgsWithVersionException(1),
	Run: func(cmd *cobra.Command, args []string) {
		var client = &http.Client{
			Transport: &http.Transport{TLSClientConfig: &tls.Config{InsecureSkipVerify: false}},
			Timeout:   10 * time.Second}

		const CMD = "datasetDeleter"

		deletionCode, _ := cmd.Flags().GetString("deletionCode")
		deletionMessage, _ := cmd.Flags().GetString("deletionMessage")
		nonInteractiveFlag, _ := cmd.Flags().GetBool("nonInteractive")
		testenvFlag, _ := cmd.Flags().GetBool("testenv")
		devenvFlag, _ := cmd.Flags().GetBool("devenv")
		scicatUrl, _ := cmd.Flags().GetString("scicat-url")
		userpass, _ := cmd.Flags().GetString("user")
		token, _ := cmd.Flags().GetString("token")
		oidc, _ := cmd.Flags().GetBool("oidc")
		showVersion, _ := cmd.Flags().GetBool("version")
		noOnlineChecks, _ := cmd.Flags().GetBool("no-online-checks")

		if datasetUtils.TestFlags != nil {
			datasetUtils.TestFlags(map[string]interface{}{
				"user":             userpass,
				"token":            token,
				"testenv":          testenvFlag,
				"devenv":           devenvFlag,
				"scicat-url":       scicatUrl,
				"nonInteractive":   nonInteractiveFlag,
				"deletionCode":     deletionCode,
				"deletionMessage":  deletionMessage,
				"version":          showVersion,
				"no-online-checks": noOnlineChecks,
			})
			return
		}

		if showVersion {
			fmt.Printf("%s\n", VERSION)
			return
		}

		// fail early, before any network access or authentication
		if err := datasetUtils.ValidateDeletionCode(deletionCode); err != nil {
			log.Fatal(err)
		}

		if noOnlineChecks {
			log.Println("Skipping version and service availability checks")
		} else {
			datasetUtils.CheckForNewVersion(client, CMD, VERSION)
			datasetUtils.CheckForServiceAvailability(client, testenvFlag, true)
		}

		config := cliutils.InputEnvironmentConfig{
			TestenvFlag: testenvFlag,
			DevenvFlag:  devenvFlag,
			ScicatUrl:   scicatUrl,
		}
		APIServer := config.ResolveAPIServer()

		if len(args) != 1 {
			log.Println("invalid number of args")
			return
		}
		pid := args[0]

		user, _, err := cliutils.Authenticate(cliutils.RealAuthenticator{}, client, APIServer, userpass, token, oidc)
		if err != nil {
			log.Fatal(err)
		}

		err = orchestrator.DeleteDataset(client, APIServer, user, pid, nonInteractiveFlag, deletionCode, deletionMessage)
		if err != nil {
			log.Fatal(err)
		}
	},
}

func init() {
	rootCmd.AddCommand(datasetDeleterCmd)

	datasetDeleterCmd.Flags().String("deletionCode", "", "Reason for the deletion (required): OBSOLETED, EXPIRED or REMOVED; for a dataset marked for deletion, the code of its mark")
	datasetDeleterCmd.Flags().String("deletionMessage", "", "Optional free-text comment recorded with the deletion")
	datasetDeleterCmd.Flags().Bool("nonInteractive", false, "Defines if no questions will be asked, just do it - make sure you know what you are doing")
	datasetDeleterCmd.Flags().Bool("testenv", false, "Use test environment (qa) instead of production environment")
	datasetDeleterCmd.Flags().Bool("devenv", false, "Use development environment instead of production environment (developers only)")

	datasetDeleterCmd.MarkFlagsMutuallyExclusive("testenv", "devenv")
}
