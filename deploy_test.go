package main

import "testing"

func TestDeployConfigs(t *testing.T) {
	for _, f := range []string{"agent", "collector", "config.full"} {
		if _, e := readConfig("deploy/" + f + ".toml"); e != nil {
			t.Fatal(e)
		}
	}
}
