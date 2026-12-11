package cmd

import (
	"testing"

	"github.com/paulscherrerinstitute/scicat-cli/v3/datasetUtils"
	"github.com/spf13/pflag"
)

func TestMainFlags(t *testing.T) {
	// test cases
	tests := []struct {
		name  string
		flags map[string]interface{}
		args  []string
	}{
		// datasetArchiver
		{
			name: "datasetArchiver test without flags",
			flags: map[string]interface{}{
				"testenv":          false,
				"devenv":           false,
				"localenv":         false,
				"noninteractive":   false,
				"version":          false,
				"user":             "",
				"token":            "",
				"tapecopies":       1,
				"ownergroup":       "a",
				"no-online-checks": false,
			},
			args: []string{"datasetArchiver", "--ownergroup", "a", "an argument placeholder"},
		},
		{
			name: "datasetArchiver test with all flags set",
			flags: map[string]interface{}{
				"testenv":          true,
				"devenv":           false,
				"localenv":         false,
				"noninteractive":   true,
				"version":          true,
				"user":             "usertest:passtest",
				"token":            "",
				"tapecopies":       6571579,
				"ownergroup":       "group1",
				"no-online-checks": true,
			},
			args: []string{
				"datasetArchiver",
				"--testenv",
				//"--devenv",
				//"--localenv",
				"--noninteractive",
				"--user",
				"usertest:passtest",
				"--tapecopies",
				"6571579",
				"--version",
				"--no-online-checks",
				"an argument placeholder",
				"--ownergroup",
				"group1",
			},
		},
		// datasetCleaner
		{
			name: "datasetCleaner test without flags",
			flags: map[string]interface{}{
				"testenv":           false,
				"devenv":            false,
				"nonInteractive":    false,
				"removeFromCatalog": false,
				"version":           false,
				"user":              "",
				"token":             "",
			},
			args: []string{"datasetCleaner", "argument placeholder"},
		},
		{
			name: "datasetCleaner test with all flags set",
			flags: map[string]interface{}{
				"testenv":           true,
				"devenv":            false,
				"nonInteractive":    true,
				"removeFromCatalog": true,
				"version":           true,
				"user":              "usertest:passtest",
				"token":             "",
			},
			args: []string{
				"datasetCleaner",
				"--testenv",
				//"--devenv",
				"--nonInteractive",
				"--removeFromCatalog",
				"--user",
				"usertest:passtest",
				"--version",
				"argument placeholder",
			},
		},
		// datasetDeleter
		{
			name: "datasetDeleter test with required flags only",
			flags: map[string]interface{}{
				"testenv":          false,
				"devenv":           false,
				"nonInteractive":   false,
				"deletionCode":     "EXPIRED",
				"deletionMessage":  "",
				"version":          false,
				"user":             "",
				"token":            "",
				"no-online-checks": false,
			},
			args: []string{"datasetDeleter", "--deletionCode", "EXPIRED", "argument placeholder"},
		},
		{
			name: "datasetDeleter test with all flags set",
			flags: map[string]interface{}{
				"testenv":          true,
				"devenv":           false,
				"nonInteractive":   true,
				"deletionCode":     "REMOVED",
				"deletionMessage":  "obsolete data",
				"version":          true,
				"user":             "usertest:passtest",
				"token":            "",
				"no-online-checks": true,
			},
			args: []string{
				"datasetDeleter",
				"--testenv",
				"--nonInteractive",
				"--deletionCode",
				"REMOVED",
				"--deletionMessage",
				"obsolete data",
				"--user",
				"usertest:passtest",
				"--version",
				"--no-online-checks",
				"argument placeholder",
			},
		},
		// datasetGetProposal
		{
			name: "datasetGetProposal test without flags",
			flags: map[string]interface{}{
				"testenv": false,
				"devenv":  false,
				"version": false,
				"user":    "",
				"token":   "",
				"field":   "",
			},
			args: []string{"datasetGetProposal", "argument placeholder"},
		},
		{
			name: "datasetGetProposal test with all flags set",
			flags: map[string]interface{}{
				"testenv": true,
				"devenv":  false,
				"version": true,
				"user":    "usertest:passtest",
				"token":   "",
				"field":   "some field",
			},
			args: []string{
				"datasetGetProposal",
				"--testenv",
				//"--devenv",
				"--user",
				"usertest:passtest",
				"--field",
				"some field",
				"--version",
				"argument placeholder",
			},
		},
		// datasetIngestor
		{
			name: "datasetIngestor test without flags",
			flags: map[string]interface{}{
				"ingest":              false,
				"testenv":             false,
				"devenv":              false,
				"localenv":            false,
				"tunnelenv":           false,
				"scicat-url":          "",
				"noninteractive":      false,
				"copy":                false,
				"nocopy":              false,
				"autoarchive":         false,
				"allowexistingsource": false,
				"version":             false,
				"user":                "",
				"token":               "",
				"linkfiles":           "keepInternalOnly",
				"addattachment":       "",
				"addcaption":          "",
				"tapecopies":          0,
				"no-online-checks":    false,
			},
			args: []string{"datasetIngestor", "argument placeholder"},
		},
		{ // note: the environment flags are mutually exclusive, not all of them can be set at once
			name: "datasetIngestor test with (almost) all flags set",
			flags: map[string]interface{}{
				"ingest":              true,
				"testenv":             true,
				"devenv":              false,
				"localenv":            false,
				"tunnelenv":           false,
				"scicat-url":          "http://someurl.localhost/",
				"rsync-url":           "somewhere.localhost",
				"noninteractive":      true,
				"copy":                true,
				"nocopy":              false,
				"autoarchive":         true,
				"allowexistingsource": true,
				"version":             true,
				"user":                "usertest:passtest",
				"token":               "",
				"linkfiles":           "somerandomstring",
				"addattachment":       "random attachment string",
				"addcaption":          "a seemingly random caption",
				"tapecopies":          6571579,
				"no-online-checks":    true,
			},
			args: []string{
				"datasetIngestor",
				"--ingest",
				"--testenv",
				//"--localenv",
				//"--tunnelenv",
				"--scicat-url",
				"http://someurl.localhost/",
				"--rsync-url",
				"somewhere.localhost",
				"--noninteractive",
				"--user",
				"usertest:passtest",
				"--copy",
				"--tapecopies",
				"6571579",
				"--autoarchive",
				"--linkfiles",
				"somerandomstring",
				"--allowexistingsource",
				"--addattachment",
				"random attachment string",
				"--addcaption",
				"a seemingly random caption",
				"--version",
				"--no-online-checks",
				"argument placeholder",
			},
		},
		// datasetPublishData
		{
			name: "datasetPublishData test without flags",
			flags: map[string]interface{}{
				"publish":       false,
				"testenv":       false,
				"devenv":        false,
				"version":       false,
				"publisheddata": "",
				"user":          "",
				"token":         "",
			},
			args: []string{"datasetPublishData"},
		},
		{
			name: "datasetPublishData test with (almost) all flags set",
			flags: map[string]interface{}{
				"publish":       true,
				"testenv":       true,
				"devenv":        false,
				"version":       true,
				"publisheddata": "some data that was published",
				"user":          "usertest:passtest",
				"token":         "",
			},
			args: []string{
				"datasetPublishData",
				"--publish",
				"--publisheddata",
				"some data that was published",
				"--testenv",
				"--user",
				"usertest:passtest",
				"--version",
			},
		},
		// datasetPublishDataRetrieve
		{
			name: "datasetPublishDataRetrieve test without flags",
			flags: map[string]interface{}{
				"retrieve":      false,
				"testenv":       false,
				"devenv":        false,
				"version":       false,
				"user":          "",
				"token":         "",
				"publisheddata": "",
			},
			args: []string{"datasetPublishDataRetrieve"},
		},
		{
			name: "datasetPublishDataRetrieve test with (almost) all flags set",
			flags: map[string]interface{}{
				"retrieve":      true,
				"testenv":       true,
				"devenv":        false,
				"version":       true,
				"user":          "usertest:passtest",
				"token":         "",
				"publisheddata": "some data that was published",
			},
			args: []string{
				"datasetPublishDataRetrieve",
				"--retrieve",
				"--testenv",
				"--user",
				"usertest:passtest",
				"--publisheddata",
				"some data that was published",
				"--version",
			},
		},
		// datasetRetriever
		{
			name: "datasetRetriever test without flags",
			flags: map[string]interface{}{
				"retrieve":   false,
				"nochksum":   false,
				"testenv":    false,
				"devenv":     false,
				"version":    false,
				"user":       "",
				"token":      "",
				"dataset":    "",
				"ownergroup": "",
			},
			args: []string{"datasetRetriever", "placeholder arg"},
		},
		{
			name: "datasetRetriever test with (almost) all flags set",
			flags: map[string]interface{}{
				"retrieve":   true,
				"nochksum":   true,
				"testenv":    true,
				"devenv":     false,
				"version":    true,
				"user":       "usertest:passtest",
				"token":      "",
				"dataset":    "some dataset",
				"ownergroup": "some owners",
			},
			args: []string{
				"datasetRetriever",
				"--retrieve",
				"--nochksum",
				"--testenv",
				"--user",
				"usertest:passtest",
				"--dataset",
				"some dataset",
				"--ownergroup",
				"some owners",
				"--version",
				"placeholder arg",
			},
		},
		// waitForJobFinished
		{
			name: "waitForJobFinished test without flags",
			flags: map[string]interface{}{
				"testenv": false,
				"devenv":  false,
				"version": false,
				"user":    "",
				"token":   "",
				"job":     "",
			},
			args: []string{"waitForJobFinished"},
		},
		{
			name: "waitForJobFinsihed with (almost) all flags set",
			flags: map[string]interface{}{
				"testenv": true,
				"devenv":  false,
				"version": true,
				"user":    "usertest:passtest",
				"token":   "",
				"job":     "some job to wait for",
			},
			args: []string{
				"waitForJobFinished",
				"--testenv",
				"--user",
				"usertest:passtest",
				"--job",
				"some job to wait for",
				"--version",
			},
		},
	}

	// running test cases
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			//flag.CommandLine = flag.NewFlagSet(test.name, flag.ExitOnError)
			datasetUtils.TestFlags = func(flags map[string]interface{}) {
				passing := true
				for flag := range test.flags {
					if flags[flag] != test.flags[flag] {
						t.Logf("%s's value should be \"%v\" but it's \"%v\", or non-matching type", flag, test.flags[flag], flags[flag])
						passing = false
					}
				}
				if !passing {
					t.Fail()
				}
			}

			rootCmd.PersistentFlags().VisitAll(func(flag *pflag.Flag) {
				flag.Value.Set(flag.DefValue)
				flag.Changed = false
			})

			rootCmd.SetArgs(test.args)
			Execute()
		})
	}
}
