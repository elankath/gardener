// SPDX-FileCopyrightText: Contributors to the Gardener project
//
// SPDX-License-Identifier: Apache-2.0

package helper

import (
	"fmt"
	"os"
	"path/filepath"

	"k8s.io/component-base/version"

	nodeagentconfigv1alpha1 "github.com/gardener/gardener/pkg/apis/config/nodeagent/v1alpha1"
)

// GetDefaultConfigFilePath returns the default file path on the worker node that contains the configuration of the gardener-node-agent.
func GetDefaultConfigFilePath() string {
	return GetConfigFilePath(nodeagentconfigv1alpha1.BaseDir)
}

// GetConfigFilePath generates the file path on the worker node that contains the configuration of the gardener-node-agent with a baseDir.
//
// RadicalInPlaceUpdatePoC: the PoC binary carries a dirty git version (e.g. v1.156.0-<hash>-dirty)
// that does not match the versioned config file written by gardenlet (e.g. config-v1.156.1.yaml).
// To make the PoC binary resilient to this mismatch, we fall back to any config-v*.yaml file
// present in the directory when the exact version-stamped path does not exist. This is safe
// because there is always exactly one config file in the directory at any point in time.
func GetConfigFilePath(baseDir string) string {
	exact := fmt.Sprintf("%s/config-%s.yaml", baseDir, version.Get().GitVersion)
	matches, err := filepath.Glob(fmt.Sprintf("%s/config-v*.yaml", baseDir))
	if err != nil || len(matches) == 0 {
		return exact
	}
	for _, m := range matches {
		if m == exact {
			return exact
		}
	}
	// Exact match not found: use the first config-v*.yaml present.
	fmt.Fprintf(os.Stderr, "RadicalInPlaceUpdatePoC: config file %q not found, falling back to %q\n", exact, matches[0])
	return matches[0]
}
