package command

import (
	"fmt"
	"maps"
	"slices"

	"github.com/ad3n/kmt/v3/pkg/config"
)

type reportTarget struct {
	Connection string
	Schema     string
}

func resolveTargets(cfg *config.Migration, target string, extra []string, schema, from, exclude string) ([]reportTarget, error) {
	var reference *config.Connection
	if from != "" {
		reference = cfg.Connections[from]
		if reference == nil {
			return nil, fmt.Errorf("unknown source connection %q", from)
		}
	}

	names := []string{target}
	cluster, isCluster := cfg.Clusters[target]
	if isCluster {
		if cfg.Connections[target] != nil {
			return nil, fmt.Errorf("ambiguous target %q is both a connection and a cluster", target)
		}

		names = slices.Clone(cluster)
	}

	if exclude != "" {
		if !isCluster {
			return nil, fmt.Errorf("--exclude requires a cluster target")
		}

		names = slices.DeleteFunc(names, func(name string) bool { return name == exclude })
	}

	for _, name := range extra {
		if cfg.Connections[name] == nil {
			return nil, fmt.Errorf("unknown target connection %q", name)
		}
	}

	names = append(names, extra...)
	slices.Sort(names)
	names = slices.Compact(names)
	var result []reportTarget
	for _, name := range names {
		connection := cfg.Connections[name]
		if connection == nil {
			return nil, fmt.Errorf("unknown target connection %q", name)
		}

		if schema != "" {
			if _, ok := connection.Schemas[schema]; !ok {
				return nil, fmt.Errorf("schema %q is not configured on %q", schema, name)
			}

			if reference != nil {
				if _, ok := reference.Schemas[schema]; !ok {
					return nil, fmt.Errorf("schema %q is not configured on source %q", schema, from)
				}
			}

			result = append(result, reportTarget{name, schema})

			continue
		}

		schemas := slices.Sorted(maps.Keys(connection.Schemas))
		count := len(result)
		for _, candidate := range schemas {
			if reference != nil {
				if _, ok := reference.Schemas[candidate]; !ok {
					continue
				}
			}

			result = append(result, reportTarget{name, candidate})
		}

		if count == len(result) {
			return nil, fmt.Errorf("no matching configured schemas for %q", name)
		}
	}

	if len(result) == 0 {
		return nil, fmt.Errorf("no targets for %q", target)
	}

	return result, nil
}
